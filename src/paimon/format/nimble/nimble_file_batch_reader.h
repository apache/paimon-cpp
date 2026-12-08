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

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_column_reader.h"
#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/format/nimble/nimble_tablet_reader.h"
#include "paimon/logging.h"
#include "paimon/reader/prefetch_file_batch_reader.h"
#include "paimon/result.h"

namespace arrow {
class Array;
class Field;
class MemoryPool;
class Schema;
}  // namespace arrow

namespace paimon {
class InputStream;
class MemoryPool;
class Metrics;
class PredicateFilter;
}  // namespace paimon

namespace paimon::nimble {

/// Reads a Nimble file one stripe at a time and returns it in batches of at most `batch_size`
/// rows. Like Parquet row groups, stripes without selected rows and stripes whose chunk
/// statistics rule out the predicate are filtered out when the read schema is set, and the
/// selection bitmap is then applied precisely to the remaining stripes. For prefetch reads, the
/// stripe is the unit of read ranges and seeks.
class NimbleFileBatchReader : public PrefetchFileBatchReader {
 public:
    static Result<std::unique_ptr<NimbleFileBatchReader>> Create(
        const std::shared_ptr<InputStream>& input, int32_t batch_size,
        const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<arrow::MemoryPool>& arrow_pool);

    ~NimbleFileBatchReader() override;

    Result<ReadBatch> NextBatch() override;
    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const override;
    /// Read fields must be unique and present in the file.
    Status SetReadSchema(::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
                         const std::optional<RoaringBitmap32>& selection_bitmap) override;
    /// `row_number` must start a stripe to read or lie outside all of them; reading resumes at the
    /// first stripe to read that starts at or after it.
    Status SeekToRow(uint64_t row_number) override;
    Result<uint64_t> GetNextRowToRead() const override;
    /// One range per non-empty stripe. The reader asked for them counts, from then on, the stripes
    /// no read range holds because the selection bitmap leaves no row in them, as the prefetch
    /// reader asks one of its readers before dropping those ranges and dispatching the rest.
    Result<std::vector<std::pair<uint64_t, uint64_t>>> GenReadRanges(
        bool* need_prefetch) const override;
    /// Reads only the stripes whose row ranges are in `read_ranges`.
    Status SetReadRanges(const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges) override;
    /// The file byte ranges of the projected streams of the stripes to read.
    Result<std::vector<std::pair<uint64_t, uint64_t>>> PreBufferRange() override;
    Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const override;
    Result<uint64_t> GetNumberOfRows() const override;
    std::shared_ptr<Metrics> GetReaderMetrics() const override;
    /// Releases the input stream and the file metadata the reader keeps. Metrics and the row count
    /// stay readable; reading, seeking and planning reads fail.
    void Close() override;
    bool SupportPreciseBitmapSelection() const override {
        return true;
    }

 private:
    NimbleFileBatchReader(int32_t batch_size, std::unique_ptr<TabletReader> tablet,
                          std::unique_ptr<SchemaNode> root,
                          const std::shared_ptr<arrow::Schema>& file_schema,
                          const std::shared_ptr<MemoryPool>& pool,
                          const std::shared_ptr<arrow::MemoryPool>& arrow_pool);

    void CloseInternal();
    void ResetPosition();
    /// The file rows [first, end) of `stripe`, unlike the byte ranges of its streams.
    std::pair<uint64_t, uint64_t> StripeRowRange(uint32_t stripe) const;
    /// StripeRowRange() of every stripe with rows.
    std::vector<std::pair<uint64_t, uint64_t>> AllStripeRowRanges() const;
    /// Sets the stripes to read, the filtered stripes whose row ranges are read ranges, and the
    /// stripe counters over the read ranges, which the parallel readers of a file sum to the
    /// file's counts: the reader that generated the read ranges also counts the stripes the
    /// selection bitmap leaves no row in.
    void UpdateReadableStripes();
    /// Ids of the streams of the projected fields, the root nulls stream included. A projected
    /// struct reads its own nulls stream and the streams of the fields the read names, at every
    /// level, like Parquet's leaf columns and the reference reader's streams.
    std::vector<uint32_t> ComputeProjectedStreamIds() const;
    /// Stripes with selected rows whose chunk statistics may match the predicate.
    Result<std::vector<uint32_t>> FilterStripes();
    bool HasSelectedRows(uint32_t stripe) const;
    /// Whether the chunk statistics of `stripe` may match the predicate: false only when they rule
    /// it out, so true when they are unknown or cannot tell.
    Result<bool> StripeMayMatch(uint32_t stripe);
    /// Stops pruning stripes by chunk statistics from `stripe` on, logging why at DEBUG once per
    /// reader: each of the parallel readers of a file logs it. Stripes already ruled out stay
    /// skipped.
    void DisableStatsPruning(uint32_t stripe, const std::string& reason);

    /// The URI of the file for messages, "<unknown>" when the input cannot tell it.
    std::string FileUri() const;

    /// Decodes the next stripe to read into `current_stripe_array_`; false at the end.
    Result<bool> LoadNextStripe();
    /// Selected rows of `stripe`, relative to its first row; nullopt when all rows are selected.
    Result<std::optional<std::vector<uint32_t>>> CollectSelectedRowOffsets(uint32_t stripe) const;
    /// Decodes the projected fields of the rows `selected` of `stripe`, every row when it is
    /// nullopt, in file schema types except that timestamps are decoded in the units of the read
    /// schema (`decode_fields_`). Flat fields decode the selected rows alone.
    Result<std::shared_ptr<arrow::Array>> DecodeStripe(
        uint32_t stripe, const std::optional<std::vector<uint32_t>>& selected);
    /// Casts a decoded batch to the read schema, such as its timestamp time zones.
    Result<std::shared_ptr<arrow::Array>> AlignToReadSchema(
        const std::shared_ptr<arrow::Array>& array) const;

    int32_t batch_size_;
    /// Released by Close(), with the input stream, the file tail and the stripe group metadata.
    std::unique_ptr<TabletReader> tablet_;
    std::unique_ptr<SchemaNode> root_;
    std::shared_ptr<arrow::Schema> file_schema_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<Metrics> metrics_;
    DecodeArena arena_;
    Decoder decoder_;
    /// The file's row count, kept for GetNumberOfRows() after Close() releases the tablet.
    uint64_t row_count_;
    std::vector<uint64_t> stripe_first_row_;

    // Read configuration.
    std::shared_ptr<arrow::Schema> read_schema_;
    std::vector<int32_t> projection_;
    /// The file fields of `projection_` in the types to decode them into, with the timestamp units
    /// of the read schema.
    std::vector<std::shared_ptr<arrow::Field>> decode_fields_;
    /// The schema nodes of `projection_`, reduced like `decode_fields_` to the struct fields the
    /// read names, at every level: the streams they hold are the ones read and decoded.
    std::vector<std::unique_ptr<SchemaNode>> projected_nodes_;
    /// The file schema with `decode_fields_` in place of their file fields, in whose types chunk
    /// statistics are compared with the predicate.
    std::shared_ptr<arrow::Schema> stats_schema_;
    /// ComputeProjectedStreamIds() of `projected_nodes_`, read for every stripe.
    std::vector<uint32_t> projected_stream_ids_;
    std::shared_ptr<PredicateFilter> predicate_filter_;
    std::optional<RoaringBitmap32> selection_;
    /// Whether the file was checked for chunk statistics, once, at the first stripe the predicate
    /// is evaluated for; the tablet keeps the statistics groups loaded since.
    bool stats_checked_ = false;
    /// Set by DisableStatsPruning(): chunk statistics prune no stripe from then on.
    bool stats_pruning_disabled_ = false;
    std::vector<uint32_t> target_stripes_;
    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_;
    std::vector<uint32_t> readable_stripes_;
    /// Set by GenReadRanges(); see UpdateReadableStripes().
    mutable bool generated_read_ranges_ = false;

    // Read position.
    size_t next_readable_stripe_ = 0;
    std::shared_ptr<arrow::Array> current_stripe_array_;
    int64_t current_offset_ = 0;
    uint64_t current_first_row_ = 0;
    /// File row ids of the rows of `current_stripe_array_`; empty when they are contiguous.
    std::vector<uint64_t> current_row_ids_;
    uint64_t previous_first_row_ = 0;
    std::vector<uint64_t> previous_row_ids_;
    uint64_t previous_batch_rows_ = 0;
    bool any_batch_read_ = false;
    bool closed_ = false;

    uint64_t read_rows_ = 0;
    /// Rows of the stripes read, whole stripes, before the selection drops rows.
    uint64_t stripe_rows_read_ = 0;
    uint64_t read_batch_count_ = 0;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon::nimble
