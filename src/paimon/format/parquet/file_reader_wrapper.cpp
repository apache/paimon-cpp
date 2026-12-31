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

#include "paimon/format/parquet/file_reader_wrapper.h"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <limits>

#include "arrow/io/interfaces.h"
#include "arrow/io/util_internal.h"
#include "arrow/record_batch.h"
#include "arrow/util/range.h"
#include "fmt/format.h"
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/format/parquet/column_index_filter.h"
#include "paimon/format/parquet/page_filtered_row_group_reader.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_schema_util.h"
#include "paimon/macros.h"
#include "paimon/predicate/predicate_utils.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/schema.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/page_index.h"

namespace paimon::parquet {

namespace {

// Planning and decoding repeatedly request the same offsets. Keep parsed indexes
// with this reader when no shared metadata cache is configured.
class CachedRowGroupPageIndexReader : public ::parquet::RowGroupPageIndexReader {
 public:
    explicit CachedRowGroupPageIndexReader(
        std::shared_ptr<::parquet::RowGroupPageIndexReader> reader)
        : reader_(std::move(reader)) {}

    std::shared_ptr<::parquet::ColumnIndex> GetColumnIndex(int32_t i) override {
        return reader_->GetColumnIndex(i);
    }

    std::shared_ptr<::parquet::OffsetIndex> GetOffsetIndex(int32_t i) override {
        auto found = offset_indexes_.find(i);
        if (found != offset_indexes_.end()) {
            return found->second;
        }
        auto index = reader_->GetOffsetIndex(i);
        offset_indexes_.emplace(i, index);
        return index;
    }

 private:
    std::shared_ptr<::parquet::RowGroupPageIndexReader> reader_;
    std::map<int32_t, std::shared_ptr<::parquet::OffsetIndex>> offset_indexes_;
};

// Merge overlapping ReadRanges into non-overlapping ranges while keeping adjacent
// ranges separate so downstream CoalesceReadRanges still enforces hole_size_limit
// and range_size_limit. Arrow's coalescer requires non-overlapping ranges, so this
// is necessary when combining ranges from multiple sources.
std::vector<::arrow::io::ReadRange> MergeOverlappingRanges(
    std::vector<::arrow::io::ReadRange> ranges) {
    if (ranges.size() <= 1) {
        return ranges;
    }

    // Sort by offset only when needed; column chunks are normally in file order.
    auto by_offset = [](const ::arrow::io::ReadRange& a, const ::arrow::io::ReadRange& b) {
        return a.offset < b.offset;
    };
    if (!std::is_sorted(ranges.begin(), ranges.end(), by_offset)) {
        std::sort(ranges.begin(), ranges.end(), by_offset);
    }

    size_t write_idx = 0;
    for (size_t i = 1; i < ranges.size(); ++i) {
        auto& last = ranges[write_idx];
        const auto& curr = ranges[i];
        int64_t last_end = last.offset + last.length;
        // Merge only strictly overlapping ranges; leave adjacent ranges separate for
        // CoalesceReadRanges to coalesce within range_size_limit.
        if (curr.offset < last_end) {
            // Merge: extend the last range if current extends beyond it
            int64_t curr_end = curr.offset + curr.length;
            if (curr_end > last_end) {
                last.length = curr_end - last.offset;
            }
        } else {
            // No overlap, keep as next range
            ranges[++write_idx] = curr;
        }
    }
    ranges.resize(write_idx + 1);
    return ranges;
}

// Ranges come from signed parquet metadata; a corrupt footer may hold negative or
// overflowing values. Validate before converting to uint64_t or coalescing, since
// downstream range coalescing does unchecked offset + length arithmetic on them.
Status ValidateReadRange(const ::arrow::io::ReadRange& range) {
    PAIMON_RETURN_NOT_OK(ValidateValueNonNegative(range.offset, "pre-buffer range offset"));
    PAIMON_RETURN_NOT_OK(ValidateValueNonNegative(range.length, "pre-buffer range length"));
    if (range.offset > std::numeric_limits<int64_t>::max() - range.length) {
        return Status::Invalid(fmt::format("pre-buffer range overflows: offset={}, length={}",
                                           range.offset, range.length));
    }
    return Status::OK();
}

}  // namespace

Result<std::unique_ptr<FileReaderWrapper>> FileReaderWrapper::Create(
    std::unique_ptr<::parquet::arrow::FileReader>&& file_reader, int64_t batch_size,
    bool enable_offset_index_cache, int64_t prefetch_budget, int64_t prefetch_row_groups,
    std::unique_ptr<ParquetMetadataCache> metadata_cache,
    std::shared_ptr<::arrow::MemoryPool> pool) {
    try {
        if (file_reader == nullptr) {
            return Status::Invalid("file reader wrapper create failed. file reader is nullptr");
        }
        if (file_reader->properties().pre_buffer() || prefetch_budget < 0 ||
            prefetch_row_groups < 0) {
            return Status::Invalid("FileReaderWrapper requires explicit, bounded pre-buffering");
        }
        const auto metadata = file_reader->parquet_reader()->metadata();
        const int32_t row_group_count = metadata->num_row_groups();
        std::vector<std::pair<uint64_t, uint64_t>> all_row_group_ranges;
        all_row_group_ranges.reserve(row_group_count);
        TargetRowGroups all_target_row_groups;
        all_target_row_groups.reserve(row_group_count);
        uint64_t start_row_idx = 0;
        for (int32_t i = 0; i < row_group_count; i++) {
            const uint64_t end_row_idx = start_row_idx + metadata->RowGroup(i)->num_rows();
            all_row_group_ranges.emplace_back(start_row_idx, end_row_idx);
            if (start_row_idx < end_row_idx) {
                all_target_row_groups.emplace_back(i, /*is_partially_matched=*/false, RowRanges());
            }
            start_row_idx = end_row_idx;
        }
        const uint64_t num_rows = metadata->num_rows();
        if (start_row_idx != num_rows) {
            assert(false);
            return Status::Invalid(fmt::format(
                "unexpected error. row group ranges not match with num rows {}", num_rows));
        }
        std::vector<int32_t> column_indices = arrow::internal::Iota(metadata->num_columns());
        auto file_reader_wrapper = std::unique_ptr<FileReaderWrapper>(new FileReaderWrapper(
            std::move(file_reader), std::move(all_row_group_ranges), num_rows, batch_size,
            prefetch_budget, prefetch_row_groups, std::move(metadata_cache), std::move(pool)));
        file_reader_wrapper->enable_offset_index_cache_ = enable_offset_index_cache;
        PAIMON_RETURN_NOT_OK(file_reader_wrapper->PrepareForReadingLazy(
            std::move(all_target_row_groups), std::move(column_indices)));
        return file_reader_wrapper;
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::Create")
}

FileReaderWrapper::~FileReaderWrapper() {
    ResetPrefetchWindow();
}

Result<std::shared_ptr<arrow::Schema>> FileReaderWrapper::GetSchema() const {
    try {
        std::shared_ptr<arrow::Schema> file_schema;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(file_reader_->GetSchema(&file_schema));
        if (auto* parquet_reader = file_reader_->parquet_reader()) {
            if (const auto& metadata = parquet_reader->metadata()) {
                return RestoreGeospatialMetadata(file_schema, *metadata->schema());
            }
        }
        return file_schema;
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::GetSchema")
}

Status FileReaderWrapper::Close() {
    try {
        ScopeGuard reset([this]() { ResetPrefetchWindow(); });
        SetCurrentRowGroup(target_row_groups_.size());
        pending_seek_row_group_idx_.reset();
        reader_initialized_ = true;
        if (current_page_filtered_reader_) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(current_page_filtered_reader_->Close());
        }
        if (batch_reader_) {
            PAIMON_RETURN_NOT_OK_FROM_ARROW(batch_reader_->Close());
        }
        return Status::OK();
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::Close")
}

FileReaderWrapper::FileReaderWrapper(
    std::unique_ptr<::parquet::arrow::FileReader>&& file_reader,
    std::vector<std::pair<uint64_t, uint64_t>> all_row_group_ranges, uint64_t num_rows,
    int64_t batch_size, int64_t prefetch_budget, int64_t prefetch_row_groups,
    std::unique_ptr<ParquetMetadataCache> metadata_cache, std::shared_ptr<::arrow::MemoryPool> pool)
    : file_reader_(std::move(file_reader)),
      all_row_group_ranges_(std::move(all_row_group_ranges)),
      pool_(std::move(pool)),
      batch_size_(batch_size),
      prefetch_budget_(prefetch_budget),
      max_prefetch_row_groups_(prefetch_row_groups),
      num_rows_(num_rows),
      metadata_cache_(std::move(metadata_cache)) {}

void FileReaderWrapper::RetirePrefetchedRowGroupsBefore(uint64_t index) {
    while (!prefetched_row_groups_.empty() && prefetched_row_groups_.front().target_index < index) {
        const auto& group = prefetched_row_groups_.front();
        // Wait for all submitted async reads for this group to finish before releasing the
        // cache and its reservation. Without this, async pread callbacks (e.g., JindoSDK)
        // may fire after the underlying buffers and memory pool are freed.
        group.cache->WaitForInFlight();
        reserved_prefetch_bytes_ -= group.bytes;
        prefetched_row_groups_.pop_front();
    }
}

void FileReaderWrapper::ResetRowGroupReaders() {
    batch_reader_.reset();
    current_page_filtered_reader_.reset();
    current_row_group_opened_ = false;
    file_reader_->parquet_reader()->SetPreBufferCache(nullptr);
}

void FileReaderWrapper::ResetPrefetchWindow() {
    ResetRowGroupReaders();
    RetirePrefetchedRowGroupsBefore(target_row_groups_.size());
    pending_prefetch_plan_.reset();
    next_prefetch_row_group_idx_ = current_row_group_idx_;
}

uint64_t FileReaderWrapper::NextReadableRowGroup(uint64_t index) const {
    for (; index < target_row_groups_.size(); ++index) {
        const auto& target = target_row_groups_[index];
        if (!target.IsExcludedByReadRange()) {
            const auto& range = all_row_group_ranges_[target.GetRowGroupIndex()];
            if (range.first != range.second) {
                break;
            }
        }
    }
    return index;
}

void FileReaderWrapper::SetCurrentRowGroup(uint64_t index) {
    current_row_group_idx_ = index;
    filtered_row_offset_ = 0;
    next_row_to_read_ =
        index < target_row_groups_.size()
            ? all_row_group_ranges_[target_row_groups_[index].GetRowGroupIndex()].first
            : num_rows_;
}

void FileReaderWrapper::AdvanceToNextRowGroup() {
    current_page_filtered_reader_.reset();
    current_row_group_opened_ = false;
    file_reader_->parquet_reader()->SetPreBufferCache(nullptr);
    SetCurrentRowGroup(NextReadableRowGroup(current_row_group_idx_ + 1));
    if (current_row_group_idx_ >= target_row_groups_.size()) {
        batch_reader_.reset();
    }
    RetirePrefetchedRowGroupsBefore(current_row_group_idx_);
}

void FileReaderWrapper::InitializeReadPosition() {
    SetCurrentRowGroup(NextReadableRowGroup(pending_seek_row_group_idx_.value_or(0)));
    next_prefetch_row_group_idx_ = current_row_group_idx_;
    pending_seek_row_group_idx_.reset();
    previous_first_row_ = std::numeric_limits<uint64_t>::max();
    reader_initialized_ = true;
}

Status FileReaderWrapper::SeekToRow(uint64_t row_number) {
    try {
        uint64_t i = NextReadableRowGroup(0);
        for (; i < target_row_groups_.size(); i = NextReadableRowGroup(i + 1)) {
            int32_t rg_id = target_row_groups_[i].GetRowGroupIndex();
            auto [rg_start, rg_end] = all_row_group_ranges_[rg_id];
            if (row_number > rg_start && row_number < rg_end) {
                return Status::Invalid(
                    fmt::format("seek to row failed. row number {} should not be in the middle of "
                                "readable range",
                                row_number));
            }
            if (rg_start >= row_number) {
                break;
            }
        }
        const bool reuse_window = i >= current_row_group_idx_ && i <= next_prefetch_row_group_idx_;
        SetCurrentRowGroup(i);
        if (reuse_window) {
            ResetRowGroupReaders();
            RetirePrefetchedRowGroupsBefore(i);
        } else {
            ResetPrefetchWindow();
        }
        if (!reader_initialized_) {
            pending_seek_row_group_idx_ = i;
        }
        return Status::OK();
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::SeekToRow")
}

Result<std::shared_ptr<arrow::RecordBatch>> FileReaderWrapper::NextPageFiltered() {
    const auto& target = target_row_groups_[current_row_group_idx_];
    const uint64_t rg_start = all_row_group_ranges_[target.GetRowGroupIndex()].first;
    const auto& row_ranges = target.GetRowRanges();

    std::shared_ptr<arrow::RecordBatch> record_batch;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(current_page_filtered_reader_->ReadNext(&record_batch));
    if (record_batch) {
        auto original_row = row_ranges.MapFilteredIndexToOriginalRow(filtered_row_offset_);
        previous_first_row_ = rg_start + static_cast<uint64_t>(original_row.value_or(0));
        filtered_row_offset_ += record_batch->num_rows();
        auto next_original_row = row_ranges.MapFilteredIndexToOriginalRow(filtered_row_offset_);
        if (next_original_row.has_value()) {
            next_row_to_read_ = rg_start + static_cast<uint64_t>(*next_original_row);
        } else {
            AdvanceToNextRowGroup();
        }
        return record_batch;
    }

    AdvanceToNextRowGroup();
    return std::shared_ptr<arrow::RecordBatch>();
}

Result<std::shared_ptr<arrow::RecordBatch>> FileReaderWrapper::NextFullyMatched() {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::RecordBatch> record_batch,
                                      batch_reader_->Next());
    if (!record_batch) {
        return std::shared_ptr<arrow::RecordBatch>();
    }
    // Large binary columns (exceed 2GB) may split at different row boundaries. TableBatchReader
    // aligns their chunks by slicing columns, which may leave non-zero child offsets.
    PAIMON_ASSIGN_OR_RAISE(record_batch,
                           ArrowUtils::NormalizeRecordBatchOffsets(record_batch, pool_.get()));

    int32_t rg_id = target_row_groups_[current_row_group_idx_].GetRowGroupIndex();
    uint64_t rg_end = all_row_group_ranges_[rg_id].second;
    int64_t num_rows = record_batch->num_rows();

    previous_first_row_ = next_row_to_read_;
    if (next_row_to_read_ + num_rows < rg_end) {
        next_row_to_read_ += num_rows;
    } else if (next_row_to_read_ + num_rows == rg_end) {
        AdvanceToNextRowGroup();
    } else {
        return Status::Invalid(
            fmt::format("Next failed. next_row_to_read {} + num_rows {} exceeds row group end {}",
                        next_row_to_read_, num_rows, rg_end));
    }
    return record_batch;
}

std::shared_ptr<::parquet::RowGroupPageIndexReader> FileReaderWrapper::GetRowGroupPageIndexReader(
    int32_t row_group_index, const std::vector<int32_t>& column_indices) {
    // Bitmap trimming can request indexes before PrepareForReadingLazy sets the new projection.
    if (!metadata_cache_ && page_index_columns_ != column_indices) {
        row_group_page_index_readers_.clear();
        page_index_columns_ = column_indices;
    }
    if (column_indices.empty()) {
        return nullptr;
    }
    auto cached = row_group_page_index_readers_.find(row_group_index);
    if (cached != row_group_page_index_readers_.end()) {
        return cached->second;
    }

    std::shared_ptr<::parquet::RowGroupPageIndexReader> row_group_page_index_reader;
    auto page_index_reader = GetPageIndexReader();
    if (page_index_reader) {
        if (metadata_cache_) {
            row_group_page_index_reader = metadata_cache_->CreateRowGroupReader(
                std::move(page_index_reader), row_group_index,
                file_reader_->parquet_reader()->metadata()->RowGroup(row_group_index));
            // Avoid retaining entire groups after eviction unless local caching was requested.
            if (!enable_offset_index_cache_) {
                return row_group_page_index_reader;
            }
        } else {
            // Arrow copies the range into the row-group reader. Clear the file-level hint
            // before a predicate reader requests its own columns and index types.
            const std::vector<int32_t> row_groups = {row_group_index};
            ScopeGuard clear_hint([&]() { page_index_reader->WillNotNeed(row_groups); });
            page_index_reader->WillNeed(row_groups, column_indices,
                                        {/*column_index=*/false, /*offset_index=*/true});
            row_group_page_index_reader = page_index_reader->RowGroup(row_group_index);
            if (row_group_page_index_reader && enable_offset_index_cache_) {
                row_group_page_index_reader =
                    std::make_shared<CachedRowGroupPageIndexReader>(row_group_page_index_reader);
            }
        }
    }

    // To avoid OOM, limit the number of row group page index readers cached in memory.
    constexpr int32_t kMaxRowGroupPageIndexReaders = 1024;
    if (row_group_page_index_readers_.size() < kMaxRowGroupPageIndexReaders) {
        row_group_page_index_readers_.emplace(row_group_index, row_group_page_index_reader);
    }
    return row_group_page_index_reader;
}

Result<std::shared_ptr<arrow::RecordBatch>> FileReaderWrapper::Next() {
    try {
        if (PAIMON_UNLIKELY(!reader_initialized_)) {
            InitializeReadPosition();
        }

        while (current_row_group_idx_ < target_row_groups_.size()) {
            if (!current_row_group_opened_) {
                PAIMON_RETURN_NOT_OK(FillPrefetchWindow());
                PAIMON_RETURN_NOT_OK(OpenCurrentRowGroup());
            }
            bool is_partially_matched =
                target_row_groups_[current_row_group_idx_].IsPartiallyMatched();
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::RecordBatch> batch,
                                   is_partially_matched ? NextPageFiltered() : NextFullyMatched());
            if (batch) {
                return batch;
            } else if (!is_partially_matched) {
                break;
            }
        }

        previous_first_row_ = next_row_to_read_;
        return std::shared_ptr<arrow::RecordBatch>();
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::Next")
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> FileReaderWrapper::GetRowGroupRanges(
    const std::set<int32_t>& row_group_indices) const {
    std::vector<std::pair<uint64_t, uint64_t>> row_group_ranges;
    for (auto row_group_index : row_group_indices) {
        if (static_cast<size_t>(row_group_index) >= all_row_group_ranges_.size()) {
            return Status::Invalid(fmt::format("row group index {} is out of bound {}",
                                               row_group_index, all_row_group_ranges_.size()));
        }
        row_group_ranges.push_back(all_row_group_ranges_[row_group_index]);
    }
    return row_group_ranges;
}

void FileReaderWrapper::EraseEmptyRowGroups(TargetRowGroups* target_row_groups) const {
    // Arrow skips empty row groups when producing batches.
    std::erase_if(*target_row_groups, [this](const TargetRowGroup& target_rg) {
        const int32_t rg_idx = target_rg.GetRowGroupIndex();
        if (rg_idx < 0 || static_cast<size_t>(rg_idx) >= all_row_group_ranges_.size()) {
            return false;
        }
        const auto& range = all_row_group_ranges_[rg_idx];
        return range.first >= range.second;
    });
}

Status FileReaderWrapper::PrepareForReadingLazy(TargetRowGroups target_row_groups,
                                                std::vector<int32_t> column_indices) {
    ResetPrefetchWindow();
    EraseEmptyRowGroups(&target_row_groups);
    target_row_groups_ = std::move(target_row_groups);
    target_column_indices_ = std::move(column_indices);
    reader_initialized_ = false;
    pending_seek_row_group_idx_.reset();
    return Status::OK();
}

Result<std::vector<::arrow::io::ReadRange>> FileReaderWrapper::CollectRowGroupRanges(
    const TargetRowGroup& target) {
    try {
        auto* parquet_reader = file_reader_->parquet_reader();
        int32_t rg_index = target.GetRowGroupIndex();
        std::vector<::arrow::io::ReadRange> ranges;
        if (target.IsPartiallyMatched()) {
            // Page-filtered RGs: only matching page byte ranges.
            ranges = PageFilteredRowGroupReader::ComputePageRanges(
                target, target_column_indices_,
                GetRowGroupPageIndexReader(rg_index, target_column_indices_), parquet_reader);
        } else {
            // Fully-matched RGs: entire column chunk ranges.
            auto rg_metadata = parquet_reader->metadata()->RowGroup(rg_index);
            ranges.reserve(target_column_indices_.size());
            for (int32_t col_idx : target_column_indices_) {
                auto col_chunk = rg_metadata->ColumnChunk(col_idx);
                int64_t offset = col_chunk->data_page_offset();
                if (col_chunk->has_dictionary_page() && col_chunk->dictionary_page_offset() > 0) {
                    offset = std::min(offset, col_chunk->dictionary_page_offset());
                }
                ranges.push_back({offset, col_chunk->total_compressed_size()});
            }
        }
        for (const auto& range : ranges) {
            PAIMON_RETURN_NOT_OK(ValidateReadRange(range));
        }
        return ranges;
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::CollectRowGroupRanges")
}

Result<std::vector<std::pair<uint64_t, uint64_t>>> FileReaderWrapper::GetPreBufferRanges() {
    std::vector<std::pair<uint64_t, uint64_t>> pre_buffer_ranges;
    for (const auto& target : target_row_groups_) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<::arrow::io::ReadRange> ranges,
                               CollectRowGroupRanges(target));
        for (const auto& range : ranges) {
            pre_buffer_ranges.emplace_back(static_cast<uint64_t>(range.offset),
                                           static_cast<uint64_t>(range.length));
        }
    }
    return pre_buffer_ranges;
}

Result<FileReaderWrapper::PrefetchPlan> FileReaderWrapper::PlanRowGroupPrefetch(
    const TargetRowGroup& target) {
    PAIMON_ASSIGN_OR_RAISE(std::vector<::arrow::io::ReadRange> ranges,
                           CollectRowGroupRanges(target));
    ranges = MergeOverlappingRanges(std::move(ranges));
    int64_t bytes = 0;
    for (const auto& range : ranges) {
        if (range.length > std::numeric_limits<int64_t>::max() - bytes) {
            return Status::Invalid("pre-buffer range total bytes overflows int64");
        }
        bytes += range.length;
    }
    if (bytes == 0) {
        return PrefetchPlan{{}, 0};
    }

    const auto& options = file_reader_->properties().cache_options();
    if (options.hole_size_limit == 0) {
        return PrefetchPlan{std::move(ranges), bytes};
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
        std::vector<::arrow::io::ReadRange> coalesced,
        ::arrow::io::internal::CoalesceReadRanges(ranges, options.hole_size_limit,
                                                  options.range_size_limit));
    int64_t coalesced_bytes = 0;
    bool coalesced_overflow = false;
    for (const auto& range : coalesced) {
        if (range.length > std::numeric_limits<int64_t>::max() - coalesced_bytes) {
            coalesced_overflow = true;
            break;
        }
        coalesced_bytes += range.length;
    }
    // Coalesce if within budget, or for oversized groups prefetched only as the current group.
    if (!coalesced_overflow && (coalesced_bytes <= prefetch_budget_ || bytes > prefetch_budget_)) {
        return PrefetchPlan{std::move(coalesced), coalesced_bytes};
    }
    return PrefetchPlan{std::move(ranges), bytes};
}

Status FileReaderWrapper::FillPrefetchWindow() {
    if (prefetch_budget_ == 0 || target_column_indices_.empty()) {
        return Status::OK();
    }

    auto* parquet_reader = file_reader_->parquet_reader();
    auto options = file_reader_->properties().cache_options();
    // Prevent the cache from adding gaps beyond the byte reservation.
    options.hole_size_limit = 0;
    ::arrow::io::IOContext io_context(pool_.get());

    while (next_prefetch_row_group_idx_ < target_row_groups_.size()) {
        const bool is_current = next_prefetch_row_group_idx_ == current_row_group_idx_;
        if (!is_current) {
            const bool current_is_prefetched =
                !prefetched_row_groups_.empty() &&
                prefetched_row_groups_.front().target_index == current_row_group_idx_;
            const int64_t prefetched_lookahead =
                static_cast<int64_t>(prefetched_row_groups_.size()) -
                (current_is_prefetched ? 1 : 0);
            if (prefetched_lookahead >= max_prefetch_row_groups_ ||
                reserved_prefetch_bytes_ >= prefetch_budget_) {
                break;
            }
        }
        if (!pending_prefetch_plan_) {
            auto plan = PlanRowGroupPrefetch(target_row_groups_[next_prefetch_row_group_idx_]);
            if (!plan.ok() && !is_current) {
                // An error in a future group must not interrupt the current group.
                break;
            }
            PAIMON_ASSIGN_OR_RAISE(pending_prefetch_plan_, std::move(plan));
        }
        const int64_t bytes = pending_prefetch_plan_->bytes;
        if (!is_current && (bytes == 0 || bytes > prefetch_budget_ - reserved_prefetch_bytes_)) {
            break;
        }
        if (bytes > 0) {
            auto cache = parquet_reader->MakePreBufferCache(io_context, options);
            prefetched_row_groups_.push_back({next_prefetch_row_group_idx_, bytes, cache});
            reserved_prefetch_bytes_ += bytes;
            // A range cache miss or I/O error can be served by the underlying file.
            [[maybe_unused]] auto status = cache->Cache(std::move(pending_prefetch_plan_->ranges));
        }
        pending_prefetch_plan_.reset();
        next_prefetch_row_group_idx_ = NextReadableRowGroup(next_prefetch_row_group_idx_ + 1);
    }
    return Status::OK();
}

Status FileReaderWrapper::OpenCurrentRowGroup() {
    auto* parquet_reader = file_reader_->parquet_reader();
    const auto& target = target_row_groups_[current_row_group_idx_];
    const bool page_filtered = target.IsPartiallyMatched();
    if (!prefetched_row_groups_.empty() &&
        prefetched_row_groups_.front().target_index == current_row_group_idx_) {
        parquet_reader->SetPreBufferCache(prefetched_row_groups_.front().cache);
    } else if (page_filtered && !target_column_indices_.empty()) {
        // Positional I/O lets the decoder skip unselected page bodies.
        parquet_reader->SetPreBufferCache(parquet_reader->MakePreBufferCache(
            ::arrow::io::IOContext(pool_.get()), file_reader_->properties().cache_options()));
    } else {
        parquet_reader->SetPreBufferCache(nullptr);
    }

    if (!page_filtered) {
        if (!batch_reader_) {
            std::vector<int32_t> fully_matched_row_groups;
            for (uint64_t i = current_row_group_idx_; i < target_row_groups_.size();
                 i = NextReadableRowGroup(i + 1)) {
                if (!target_row_groups_[i].IsPartiallyMatched()) {
                    fully_matched_row_groups.push_back(target_row_groups_[i].GetRowGroupIndex());
                }
            }
            PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
                batch_reader_, file_reader_->GetRecordBatchReader(fully_matched_row_groups,
                                                                  target_column_indices_));
        }
        current_row_group_opened_ = true;
        return Status::OK();
    }
    const int32_t row_group_index = target.GetRowGroupIndex();
    const int64_t max_chunk_size =
        batch_size_ > 0 ? batch_size_ : std::numeric_limits<int64_t>::max();
    PAIMON_ASSIGN_OR_RAISE(current_page_filtered_reader_,
                           PageFilteredRowGroupReader::ReadFilteredRowGroup(
                               target, target_column_indices_, max_chunk_size,
                               GetRowGroupPageIndexReader(row_group_index, target_column_indices_),
                               pool_, file_reader_.get()));
    current_row_group_opened_ = true;
    return Status::OK();
}

Status FileReaderWrapper::PrepareForReading(const std::vector<TargetRowGroup>& target_row_groups,
                                            const std::vector<int32_t>& column_indices) {
    try {
        PAIMON_RETURN_NOT_OK(PrepareForReadingLazy(target_row_groups, column_indices));
        InitializeReadPosition();
        return FillPrefetchWindow();
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::PrepareForReading")
}

Status FileReaderWrapper::ApplyReadRanges(
    const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges) {
    // A read-range change invalidates any seek recorded before initialization.
    pending_seek_row_group_idx_.reset();
    ResetPrefetchWindow();
    const std::set<std::pair<uint64_t, uint64_t>> selected_ranges(read_ranges.begin(),
                                                                  read_ranges.end());
    for (auto& target : target_row_groups_) {
        const auto& row_group_range = all_row_group_ranges_[target.GetRowGroupIndex()];
        target.SetExcludedByReadRange(selected_ranges.count(row_group_range) == 0);
    }
    reader_initialized_ = false;
    return Status::OK();
}

std::shared_ptr<::parquet::PageIndexReader> FileReaderWrapper::GetPageIndexReader() {
    try {
        return file_reader_->parquet_reader()->GetPageIndexReader();
    } catch (...) {
        // Page index is optional; degrade gracefully if the metadata read throws.
        return nullptr;
    }
}

Result<RowRanges> FileReaderWrapper::CalculateFilteredRowRanges(
    int32_t row_group_index, const std::shared_ptr<Predicate>& predicate,
    const std::map<std::string, int32_t>& column_name_to_index) {
    try {
        auto meta_data = file_reader_->parquet_reader()->metadata();
        int64_t row_count = meta_data->RowGroup(row_group_index)->num_rows();

        if (!predicate) {
            return RowRanges::CreateSingle(row_count);
        }

        auto page_index_reader = GetPageIndexReader();
        if (!page_index_reader) {
            return RowRanges::CreateSingle(row_count);
        }
        std::set<std::string> field_names;
        PAIMON_RETURN_NOT_OK(PredicateUtils::GetAllNames(predicate, &field_names));
        std::vector<int32_t> predicate_columns;
        for (const auto& name : field_names) {
            auto it = column_name_to_index.find(name);
            if (it == column_name_to_index.end()) {
                return Status::Invalid(
                    fmt::format("column '{}' not found in column_name_to_index", name));
            }
            predicate_columns.push_back(it->second);
        }
        if (predicate_columns.empty()) {
            return RowRanges::CreateSingle(row_count);
        }

        if (metadata_cache_) {
            // A shared entry needs unrestricted access to every physical leaf of this type.
            auto row_group =
                metadata_cache_->CreateRowGroupReader(std::move(page_index_reader), row_group_index,
                                                      meta_data->RowGroup(row_group_index));
            return ColumnIndexFilter::CalculateRowRanges(predicate, row_group, column_name_to_index,
                                                         meta_data->schema(), row_count);
        }

        // Arrow otherwise reads the column-index envelope of every column, including
        // potentially large min/max values in payload columns not used by the predicate.
        const std::vector<int32_t> row_groups = {row_group_index};
        ScopeGuard clear_hint([&]() { page_index_reader->WillNotNeed(row_groups); });
        page_index_reader->WillNeed(row_groups, predicate_columns,
                                    {/*column_index=*/true, /*offset_index=*/true});
        // Keep this restricted reader separate: projected payload columns still need
        // their offset indexes when the data reader is initialized later.
        return ColumnIndexFilter::CalculateRowRanges(
            predicate, page_index_reader->RowGroup(row_group_index), column_name_to_index,
            meta_data->schema(), row_count);
    }
    PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("FileReaderWrapper::CalculateFilteredRowRanges")
}

}  // namespace paimon::parquet
