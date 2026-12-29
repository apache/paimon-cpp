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

#include <cstdint>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/compute/api.h"
#include "arrow/dataset/file_parquet.h"
#include "arrow/io/caching.h"
#include "arrow/record_batch.h"
#include "arrow/type.h"
#include "arrow/type_fwd.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/format/parquet/parquet_metadata_cache.h"
#include "paimon/format/parquet/row_ranges.h"
#include "paimon/format/parquet/target_row_group.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "parquet/arrow/reader.h"
#include "parquet/page_index.h"

namespace arrow {
class Schema;
}  // namespace arrow

namespace paimon {
class Predicate;
}  // namespace paimon

namespace paimon::parquet {

// The FileReaderWrapper is a decorator class designed to support seek functionality, as well as the
// methods GetPreviousBatchFirstRowNumber and GetNextRowToRead, while bounding input pre-buffering
// with a sliding row-group window.
class FileReaderWrapper {
 public:
    ~FileReaderWrapper();

    static Result<std::unique_ptr<FileReaderWrapper>> Create(
        std::unique_ptr<::parquet::arrow::FileReader>&& reader, int64_t batch_size,
        bool enable_offset_index_cache, int64_t prefetch_budget, int64_t prefetch_row_groups,
        std::unique_ptr<ParquetMetadataCache> metadata_cache,
        std::shared_ptr<arrow::MemoryPool> pool);

    /// Seek to the specified row number.
    /// @param row_number The row to seek to (must be at a row group boundary).
    /// When the reader is not yet initialized (before the first Next()), reader construction
    /// is deferred to the first Next() to avoid eagerly initializing a batch reader that
    /// would be immediately discarded.
    Status SeekToRow(uint64_t row_number);

    /// Read the next batch of rows.
    /// @return The next RecordBatch, or nullptr if end of data.
    Result<std::shared_ptr<arrow::RecordBatch>> Next();

    /// Get the first row number of the previously returned batch. After Next() reaches EOF,
    /// returns the next unread row number (the end of the readable range).
    Result<uint64_t> GetPreviousBatchFirstRowNumber() const {
        return previous_first_row_;
    }

    /// Get the row number that will be read next.
    uint64_t GetNextRowToRead() const {
        return next_row_to_read_;
    }

    /// Get the total number of rows in the file.
    uint64_t GetNumberOfRows() const {
        return num_rows_;
    }

    /// Get the number of row groups in the file.
    int32_t GetNumberOfRowGroups() const {
        return file_reader_->num_row_groups();
    }

    /// Get the underlying Parquet file reader.
    ::parquet::arrow::FileReader* GetFileReader() {
        return file_reader_.get();
    }

    /// Get the [start, end) ranges for all row groups.
    const std::vector<std::pair<uint64_t, uint64_t>>& GetAllRowGroupRanges() const {
        return all_row_group_ranges_;
    }

    const std::vector<int32_t>& GetTargetColumnIndices() const {
        return target_column_indices_;
    }

    /// Get the Arrow schema of the file.
    Result<std::shared_ptr<arrow::Schema>> GetSchema() const;

    /// Close the batch reader and release resources.
    Status Close();

    /// Get the [start, end) ranges for the specified row groups.
    /// @param row_group_indices The row group indices to get ranges for.
    Result<std::vector<std::pair<uint64_t, uint64_t>>> GetRowGroupRanges(
        const std::set<int32_t>& row_group_indices) const;

    /// Prepare for lazy reading of the specified row groups and columns.
    /// Actual reader initialization is deferred until the first Next() call.
    Status PrepareForReadingLazy(TargetRowGroups target_row_groups,
                                 std::vector<int32_t> column_indices);

    /// Start prefetching the first window. Decoding begins on the first Next().
    Status PrepareForReading(const std::vector<TargetRowGroup>& target_row_groups,
                             const std::vector<int32_t>& column_indices);

    /// Apply read ranges to the current target_row_groups_, keeping only those
    /// whose row-group range is equal to one of the given read ranges.
    /// Resets reader state so that the next Next() call will re-initialize.
    Status ApplyReadRanges(const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges);

    /// Get the page index reader for the file.
    /// Returns nullptr if page index is not available.
    std::shared_ptr<::parquet::PageIndexReader> GetPageIndexReader();

    /// Calculate filtered row ranges for a row group based on predicate.
    /// @param row_group_index The row group index.
    /// @param predicate The predicate to evaluate.
    /// @param column_name_to_index Map from column name to column index.
    /// @return RowRanges that may contain matching rows.
    Result<RowRanges> CalculateFilteredRowRanges(
        int32_t row_group_index, const std::shared_ptr<Predicate>& predicate,
        const std::map<std::string, int32_t>& column_name_to_index);

    /// Get the page index reader for the projected physical columns of a row group.
    std::shared_ptr<::parquet::RowGroupPageIndexReader> GetRowGroupPageIndexReader(
        int32_t row_group_index, const std::vector<int32_t>& column_indices);

    /// Compute the (offset, length) byte ranges required by the current target row groups
    /// and columns. Unlike the per-reader prefetch window, this covers row groups that
    /// are excluded by read-range dispatch as well, because the shared prefetch cache must
    /// serve data consumed by all sub-readers. Relies only on file metadata, so it is safe
    /// to call before the lazy reader initialization.
    Result<std::vector<std::pair<uint64_t, uint64_t>>> GetPreBufferRanges();

 private:
    FileReaderWrapper(std::unique_ptr<::parquet::arrow::FileReader>&& file_reader,
                      std::vector<std::pair<uint64_t, uint64_t>> all_row_group_ranges,
                      uint64_t num_rows, int64_t batch_size, int64_t prefetch_budget,
                      int64_t prefetch_row_groups,
                      std::unique_ptr<ParquetMetadataCache> metadata_cache,
                      std::shared_ptr<::arrow::MemoryPool> pool);

    struct PrefetchPlan {
        std::vector<::arrow::io::ReadRange> ranges;
        int64_t bytes;
    };

    struct PrefetchedRowGroup {
        uint64_t target_index;
        int64_t bytes;
        std::shared_ptr<::arrow::io::internal::ReadRangeCache> cache;
    };

    Status FillPrefetchWindow();
    Result<PrefetchPlan> PlanRowGroupPrefetch(const TargetRowGroup& target);
    void RetirePrefetchedRowGroupsBefore(uint64_t index);
    void ResetPrefetchWindow();
    void ResetRowGroupReaders();
    void InitializeReadPosition();
    Status OpenCurrentRowGroup();
    void SetCurrentRowGroup(uint64_t index);
    uint64_t NextReadableRowGroup(uint64_t index) const;

    void AdvanceToNextRowGroup();

    Result<std::shared_ptr<arrow::RecordBatch>> NextPageFiltered();

    Result<std::shared_ptr<arrow::RecordBatch>> NextFullyMatched();

    Result<std::vector<::arrow::io::ReadRange>> CollectRowGroupRanges(const TargetRowGroup& target);

    void EraseEmptyRowGroups(TargetRowGroups* target_row_groups) const;

    std::unique_ptr<::parquet::arrow::FileReader> file_reader_;
    std::unique_ptr<arrow::RecordBatchReader> batch_reader_;
    std::unique_ptr<arrow::RecordBatchReader> current_page_filtered_reader_;

    std::vector<std::pair<uint64_t, uint64_t>> all_row_group_ranges_;
    std::vector<int32_t> target_column_indices_;

    std::shared_ptr<::arrow::MemoryPool> pool_;
    int64_t batch_size_;  // 0 means no limit
    const int64_t prefetch_budget_;
    const int64_t max_prefetch_row_groups_;

    const uint64_t num_rows_;
    uint64_t next_row_to_read_ = std::numeric_limits<uint64_t>::max();
    uint64_t previous_first_row_ = std::numeric_limits<uint64_t>::max();
    uint64_t current_row_group_idx_ = 0;
    bool current_row_group_opened_ = false;
    bool reader_initialized_ = false;
    std::optional<uint64_t> pending_seek_row_group_idx_;

    int64_t filtered_row_offset_ = 0;
    std::vector<TargetRowGroup> target_row_groups_;

    std::deque<PrefetchedRowGroup> prefetched_row_groups_;
    int64_t reserved_prefetch_bytes_ = 0;
    uint64_t next_prefetch_row_group_idx_ = 0;
    std::optional<PrefetchPlan> pending_prefetch_plan_;

    std::unique_ptr<ParquetMetadataCache> metadata_cache_;
    bool enable_offset_index_cache_ = false;

    // Arrow caches the file-level PageIndexReader, but RowGroup() creates a new reader each time.
    // Share the row-group readers across read stages for the same projection.
    std::vector<int32_t> page_index_columns_;
    std::map<int32_t, std::shared_ptr<::parquet::RowGroupPageIndexReader>>
        row_group_page_index_readers_;
};

}  // namespace paimon::parquet
