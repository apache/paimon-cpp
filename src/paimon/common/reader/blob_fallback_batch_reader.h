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

#pragma once

#include <functional>
#include <map>
#include <memory>
#include <vector>

#include "arrow/type.h"
#include "paimon/common/reader/blob_read_context.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/utils/range.h"

namespace arrow {
class Array;
class StructArray;
}  // namespace arrow

namespace paimon {

/// Merges the blob files of one data-evolution blob bunch that span multiple max sequence
/// number layers, resolving placeholder entries row by row. Aligned with Java's
/// BlobFallbackRecordReader / AllPlaceholdersRecordReader.
///
/// A data-evolution partial update rewrites only the touched rows of a blob column; the new blob
/// file records every untouched row as a placeholder entry. Reading therefore needs, per row, the
/// value from the newest layer that holds a real (non-placeholder) entry:
///
/// 1. The caller groups the blob files by max sequence number (one group per layer, newest
///    first) and, inside each group, orders them by first row id. Row id ranges the group's
///    files do not cover are represented by gap segments, which stand for all-placeholder rows.
/// 2. All groups span the same overall row id range, so with the same row-ranges selection
///    applied they yield the same number of rows and can be stepped in lockstep. A deletion
///    vector has to reach every group the same way, through the file segments' readers and
///    through the row ids the caller leaves in a gap segment's `gap_selected_ranges`.
/// 3. Each output row takes the first group, in max-sequence order, whose row is not a
///    placeholder. The blob format reader emits placeholders as BlobDefs::kPlaceholderSentinel
///    bytes for scalar BLOBs, as a one-element sentinel array for ARRAY<BLOB>, or as a two-entry
///    map with duplicate keys for MAP<..., BLOB>.
///    Older groups use a shared BlobReadContext to advance resolved rows without reading their
///    payloads and to bound each batch by the current window and unresolved row runs.
/// 4. A row that is a placeholder in every group degrades to a null blob: it keeps its
///    _ROW_ID, reports -1 as its _SEQUENCE_NUMBER, and preserves split partition values.
class BlobFallbackBatchReader : public BatchReader {
 public:
    /// One piece of a sequence group: either a reader over a single blob file (already wrapped
    /// with the usual per-file mapping readers and row selection), or a virtual gap standing for
    /// row ids the group's files do not cover. Segments must be ordered by ascending row id.
    struct Segment {
        /// Open file segment. A deferred file installs its reader on first use.
        std::unique_ptr<FileBatchReader> reader;
        /// Gap segment only: the selected row ids the gap emits (all placeholders), as sorted
        /// disjoint ranges. Must not be empty for a gap segment.
        std::vector<Range> gap_selected_ranges;
        /// File segment only: shared with the bottom blob reader before any per-file wrapping.
        std::shared_ptr<BlobReadContext> blob_context = nullptr;
        /// Opens the file and returns the context shared with its bottom reader.
        std::function<Result<std::unique_ptr<FileBatchReader>>(std::shared_ptr<BlobReadContext>*)>
            open_file = nullptr;
    };

    /// `sequence_groups` must be ordered by descending max sequence number and contain at least
    /// one group (a single group can have gaps to fill with NULLs). `read_schema` is the schema
    /// every file reader emits; it must contain exactly one blob field and may additionally contain
    /// the row-tracking fields _ROW_ID and _SEQUENCE_NUMBER (completed per file by
    /// CompleteRowTrackingFieldsBatchReader), which stay correct for rows that are a
    /// placeholder in every layer.
    static Result<std::unique_ptr<BlobFallbackBatchReader>> Create(
        std::vector<std::vector<Segment>>&& sequence_groups,
        const std::shared_ptr<arrow::Schema>& read_schema, int32_t read_batch_size,
        const std::shared_ptr<arrow::MemoryPool>& arrow_pool,
        std::map<int32_t, std::shared_ptr<arrow::Scalar>> partition_values = {});

    Result<ReadBatch> NextBatch() override;

    Result<ReadBatchWithBitmap> NextBatchWithBitmap() override;

    void Close() override;

    std::shared_ptr<Metrics> GetReaderMetrics() const override;

 private:
    /// A run of consecutive rows already fetched from one group: the whole `array` for a file
    /// segment, or `length` placeholder rows for a gap or an already resolved run (array is null).
    struct Chunk {
        std::shared_ptr<arrow::StructArray> array;
        int64_t length = 0;
        /// Newest-group gap chunks only: one row id per row, filled when _ROW_ID is requested.
        /// Empty for older groups and skipped runs.
        std::vector<int64_t> gap_row_ids;
    };

    /// Forward-only position in one group's chunks during assembly of a single output column.
    struct ChunkCursor {
        size_t chunk_idx = 0;
        int64_t chunk_start = 0;
    };

    /// Read progress of one sequence group. Move-only, matching Segment's unique_ptr member.
    struct GroupCursor {
        GroupCursor() = default;
        GroupCursor(const GroupCursor&) = delete;
        GroupCursor& operator=(const GroupCursor&) = delete;
        GroupCursor(GroupCursor&&) = default;
        GroupCursor& operator=(GroupCursor&&) = default;

        std::vector<Segment> segments;
        size_t segment_idx = 0;
        /// Position inside the current gap segment: index into gap_selected_ranges and the
        /// number of rows already emitted from that range.
        size_t gap_range_idx = 0;
        int64_t gap_range_pos = 0;
    };

    BlobFallbackBatchReader(std::vector<GroupCursor>&& groups,
                            const std::shared_ptr<arrow::Schema>& read_schema,
                            int32_t blob_field_idx, int32_t row_id_field_idx,
                            int32_t seq_num_field_idx, int32_t read_batch_size,
                            const std::shared_ptr<arrow::MemoryPool>& arrow_pool);

    /// Collects up to `want` rows from the group into chunks. Only the first group may come up
    /// short (which defines the window size); any later group ending early is a misalignment.
    /// When `group_choice` is set, only rows still choosing -1 need to be materialized. Already
    /// resolved runs advance without payload reads and are represented by unused placeholder
    /// chunks. Every batch must fit in its requested run and is consumed completely.
    Result<int64_t> FillWindow(size_t group_idx, int64_t want,
                               const std::vector<int32_t>* group_choice,
                               std::vector<Chunk>* chunks);

    /// Applies a blob-only request for the complete outer call.
    static Result<ReadBatchWithBitmap> ReadSegmentBatch(const Segment& segment, int32_t max_rows,
                                                        bool read_payload);

    /// Flags each of the `row_count` window rows of the given chunks as placeholder or not.
    Result<std::vector<bool>> ComputePlaceholderFlags(const std::vector<Chunk>& chunks,
                                                      int64_t row_count) const;

    /// Assembles one output column by stitching, per run of rows choosing the same group,
    /// slices of that group's chunks. For rows choosing no group (placeholder in every layer),
    /// _ROW_ID and partition values are kept and _SEQUENCE_NUMBER becomes -1.
    Result<std::shared_ptr<arrow::Array>> AssembleColumn(
        int32_t field_idx, const std::vector<int32_t>& group_choice,
        const std::vector<std::vector<Chunk>>& group_chunks) const;

    /// Assembles _ROW_ID values of rows [run_start, run_end) from the newest group's chunks.
    /// Requires _ROW_ID in the read schema. This group has no skipped runs, so every null-array
    /// chunk is a gap with complete gap_row_ids. Shares its cursor with runs choosing group 0.
    Result<std::shared_ptr<arrow::Array>> AssembleRowIdRun(const std::vector<Chunk>& chunks,
                                                           int64_t run_start, int64_t run_end,
                                                           ChunkCursor* cursor) const;

    std::vector<GroupCursor> groups_;
    std::shared_ptr<arrow::Schema> read_schema_;
    const int32_t blob_field_idx_;
    /// Index of _ROW_ID / _SEQUENCE_NUMBER in the read schema, -1 when not read.
    const int32_t row_id_field_idx_;
    const int32_t seq_num_field_idx_;
    const int32_t read_batch_size_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<Metrics> finished_reader_metrics_;
    std::map<int32_t, std::shared_ptr<arrow::Scalar>> partition_values_;
    bool closed_ = false;
};

}  // namespace paimon
