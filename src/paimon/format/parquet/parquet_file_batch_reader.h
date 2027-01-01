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

#include <fmt/format.h>

#include <atomic>
#include <cassert>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/io/interfaces.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"
#include "arrow/type.h"
#include "arrow/type_fwd.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/format/parquet/file_reader_wrapper.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/row_ranges.h"
#include "paimon/format/parquet/target_row_group.h"
#include "paimon/format/read_hints.h"
#include "paimon/logging.h"
#include "paimon/reader/prefetch_file_batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/utils/range.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/schema.h"
#include "parquet/properties.h"

namespace arrow {
class MemoryPool;

namespace io {
class RandomAccessFile;
}  // namespace io
}  // namespace arrow
namespace parquet {
class FileMetaData;
class SchemaDescriptor;
}  // namespace parquet
namespace paimon {
class Metrics;
class Predicate;
class RoaringBitmap32;
}  // namespace paimon

namespace paimon::parquet {

class ParquetFileBatchReader : public PrefetchFileBatchReader, public RowGroupFilter {
 public:
    static Result<std::unique_ptr<ParquetFileBatchReader>> Create(
        std::shared_ptr<arrow::io::RandomAccessFile>&& input_stream,
        const std::map<std::string, std::string>& options, int32_t batch_size,
        std::shared_ptr<::parquet::FileMetaData> file_metadata,
        std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes,
        const std::shared_ptr<arrow::MemoryPool>& pool, const std::optional<ReadHints>& hints);

    static Result<::parquet::ReaderProperties> CreateReaderProperties(
        const std::shared_ptr<arrow::MemoryPool>& pool,
        const std::map<std::string, std::string>& options, const std::optional<ReadHints>& hints);

    // For timestamp type, we return the schema stored in file, e.g., second in parquet file will
    // store as milli.
    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const override;

    Status SetReadSchema(::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
                         const std::optional<RoaringBitmap32>& selection_bitmap) override;

    Result<std::optional<std::vector<Range>>> GetRowGroupCandidateRanges(
        int64_t expected_row_count, const std::shared_ptr<Predicate>& predicate) const override;

    std::shared_ptr<Metrics> GetSkippedReaderMetrics(
        bool count_row_groups, std::optional<uint64_t> storage_read_bytes) const override;

    Status SeekToRow(uint64_t row_number) override {
        assert(reader_);
        return reader_->SeekToRow(row_number);
    }

    // The output ArrowArray retains arrow_pool_ and can outlive this reader.
    Result<ReadBatch> NextBatch() override;

    Result<std::vector<std::pair<uint64_t, uint64_t>>> GenReadRanges(
        bool* need_prefetch) const override;

    Result<std::vector<std::pair<uint64_t, uint64_t>>> PreBufferRange() override;

    Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const override {
        if (row_mapping_.empty()) {
            PAIMON_ASSIGN_OR_RAISE(uint64_t previous_first_row,
                                   reader_->GetPreviousBatchFirstRowNumber());
            if (previous_first_row == std::numeric_limits<uint64_t>::max()) {
                return Status::Invalid("No batch has been read yet.");
            } else {
                return Status::Invalid("Last batch was EOF.");
            }
        }
        if (batch_row_id >= row_mapping_.size()) {
            return Status::Invalid(
                fmt::format("batch_row_id {} is out of range, last batch row count is {}",
                            batch_row_id, row_mapping_.size()));
        }
        return row_mapping_[batch_row_id];
    }

    Result<uint64_t> GetNumberOfRows() const override {
        assert(reader_);
        return reader_->GetNumberOfRows();
    }

    Result<uint64_t> GetNextRowToRead() const override {
        assert(reader_);
        return reader_->GetNextRowToRead();
    }

    Status SetReadRanges(const std::vector<std::pair<uint64_t, uint64_t>>& read_ranges) override {
        read_ranges_ = read_ranges;
        return reader_->ApplyReadRanges(read_ranges);
    }

    std::shared_ptr<Metrics> GetReaderMetrics() const override {
        uint64_t storage = storage_read_bytes_ ? storage_read_bytes_->load() : 0;
        metrics_->SetCounter(ParquetMetrics::READ_STORAGE_BYTES, storage);
        return metrics_;
    }

    void Close() override {
        if (reader_) {
            auto status = reader_->Close();
            reader_.reset();
            (void)status;
        }
        input_stream_.reset();
    }

    bool SupportPreciseBitmapSelection() const override {
        return false;
    }

 private:
    ParquetFileBatchReader(std::shared_ptr<arrow::io::RandomAccessFile>&& input_stream,
                           std::unique_ptr<FileReaderWrapper>&& reader,
                           const std::map<std::string, std::string>& options,
                           const std::shared_ptr<arrow::MemoryPool>& arrow_pool,
                           std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes,
                           std::set<std::string> dictionary_fields, bool enable_page_index_filter);

    static Result<::parquet::ArrowReaderProperties> CreateArrowReaderProperties(
        const std::shared_ptr<arrow::MemoryPool>& pool,
        const std::map<std::string, std::string>& options, int32_t batch_size,
        const std::optional<ReadHints>& hints);

    /// Leaf column indices that are candidates for `set_read_dictionary`: non-nested STRING
    /// columns whose every data page, in every row group, is dictionary-encoded. The definition
    /// says why STRING and not every BYTE_ARRAY leaf.
    static std::set<int32_t> ResolveFullyDictionaryEncodedColumns(
        const ::parquet::FileMetaData& metadata);

    /// The file schema with the dictionary encoding of the passthrough columns removed. That
    /// encoding describes the batches this reader emits, not the types stored in the file, so
    /// everything reasoning about the file's types (projection, predicate binding) sees the
    /// logical schema and only `read_data_type_` carries the dictionaries.
    Result<std::shared_ptr<arrow::Schema>> GetLogicalFileSchema() const;

    /// Builds the read type from `read_fields`, re-applying the dictionary encoding of every
    /// passthrough column so the read type keeps describing what `NextBatch()` produces.
    std::shared_ptr<arrow::DataType> ApplyDictionaryReadTypes(
        const arrow::FieldVector& read_fields) const;

    std::shared_ptr<arrow::DataType> ApplyDictionaryReadTypes(
        const std::shared_ptr<arrow::Schema>& read_schema) const {
        return ApplyDictionaryReadTypes(read_schema->fields());
    }

    std::shared_ptr<arrow::Field> StripTopLevelDictionary(
        const std::shared_ptr<arrow::Field>& field) const;

    static void FlattenSchema(const std::shared_ptr<arrow::DataType>& type, int32_t* index,
                              std::vector<int32_t>* index_vector) {
        if (type->id() == arrow::Type::STRUCT || type->id() == arrow::Type::LIST ||
            type->id() == arrow::Type::MAP) {
            for (int32_t i = 0; i < type->num_fields(); i++) {
                auto field = type->field(i);
                auto inner_type = field->type();
                FlattenSchema(inner_type, index, index_vector);
            }
        } else {
            index_vector->push_back((*index)++);
        }
    }

    /// Advance the file's leaf index past this field and collect the projected leaves.
    static Status CollectLeafIndices(const std::shared_ptr<arrow::Field>& read_field,
                                     const std::shared_ptr<arrow::Field>& file_field,
                                     int32_t* leaf_index, std::vector<int32_t>* indices);

    /// Skip over all leaf column indices of the given file_type without collecting.
    static void SkipLeafIndices(const std::shared_ptr<arrow::DataType>& file_type,
                                int32_t* leaf_index);

    /// Compute leaf column indices by resolving top-level read_schema fields against
    /// manifest.schema_fields via a deterministic single-pass O(N + M) forward scan
    /// (first-occurrence match for duplicate names). STRUCT supports sub-field projection
    /// (unmatched sub-fields are skipped). LIST, MAP, and FIXED_SIZE_LIST require matching
    /// nested shapes.
    Result<std::vector<int32_t>> ComputeNestedColumnIndices(
        const std::shared_ptr<arrow::Schema>& read_schema,
        const ::parquet::arrow::SchemaManifest& manifest,
        const ::parquet::SchemaDescriptor* parquet_schema) const;

    Status UpdateAllTargetRowRanges(const std::vector<TargetRowGroup>& target_row_groups);

    // precondition: predicate supposed not be empty
    Result<TargetRowGroups> FilterRowGroupsByPredicate(
        const std::shared_ptr<Predicate>& predicate,
        const std::shared_ptr<arrow::Schema>& file_schema,
        const TargetRowGroups& src_row_groups) const;

    Result<TargetRowGroups> FilterRowGroupsByBitmap(const RoaringBitmap32& bitmap,
                                                    const TargetRowGroups& src_row_groups) const;

    // Apply bitmap filtering to row ranges by trimming start and end rows in pages.
    // Then apply intersection among all target columns.
    Result<TargetRowGroups> RefineRowRangesByTrimming(
        const RoaringBitmap32& bitmap, const TargetRowGroups& src_row_groups,
        const std::vector<int32_t>& column_indices) const;

    // Apply page-level bitmap filtering to a single row group across all
    // requested columns. Intersects the row group's existing ranges with the
    // per-column page ranges derived from the bitmap.
    TargetRowGroup TrimRowGroupPageRanges(const RoaringBitmap32& bitmap,
                                          const TargetRowGroup& row_group,
                                          const std::vector<int32_t>& column_indices) const;

    // Apply bitmap filtering to row ranges by coalescing nearby ranges.
    Result<TargetRowGroups> RefineRowRangesByCoalescing(
        const RoaringBitmap32& bitmap, const TargetRowGroups& src_row_groups) const;
    // Convert bitmap set bits within [start_row, end_row) to contiguous
    // row ranges, stored relative to start_row.
    static RowRanges BitmapToContiguousRanges(const RoaringBitmap32& bitmap, uint64_t start_row,
                                              uint64_t end_row);
    // Merge ranges whose inter-range gap is <= hole_size_limit.
    static RowRanges CoalesceNearbyRanges(const RowRanges& input, uint64_t hole_size_limit);

    // Compute the set of row ranges within a single column's pages that
    // overlap with the given bitmap. For each page, the bitmap is queried to
    // find the first/last matching row in each page, used to trim the page head/tail
    static RowRanges ComputeColumnPageRanges(
        const RoaringBitmap32& bitmap, const std::vector<::parquet::PageLocation>& page_locations,
        uint64_t rg_start_row, uint64_t rg_row_count);

    // Apply page-level filtering using column index.
    // Returns (filtered row groups, per-row-group RowRanges for partial matches).
    Result<TargetRowGroups> FilterRowGroupsByPageIndex(
        const std::shared_ptr<Predicate>& predicate,
        const std::map<std::string, int32_t>& column_name_to_index,
        const TargetRowGroups& src_row_groups) const;

    Status GenerateRowMapping(int64_t batch_length);

 private:
    std::map<std::string, std::string> options_;
    // hold the lifecycle of arrow memory pool.
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;

    std::shared_ptr<arrow::io::RandomAccessFile> input_stream_;
    std::unique_ptr<FileReaderWrapper> reader_;

    std::shared_ptr<arrow::DataType> read_data_type_;
    bool has_geospatial_columns_ = false;

    // Top-level file fields emitted as Arrow DictionaryArray. Empty unless
    // PARQUET_READ_ENABLE_DICTIONARY_PASSTHROUGH is on.
    std::set<std::string> dictionary_fields_;
    bool enable_page_index_filter_ = DEFAULT_PARQUET_READ_ENABLE_PAGE_INDEX_FILTER;

    std::vector<std::pair<uint64_t, uint64_t>> read_ranges_;

    std::shared_ptr<Metrics> metrics_;
    // storageReadBytes counter shared with the underlying ArrowInputStreamAdapter.
    std::shared_ptr<std::atomic<uint64_t>> storage_read_bytes_;
    std::unique_ptr<Logger> logger_;

    uint64_t read_rows_ = 0;
    uint64_t read_batch_count_ = 0;

    RowRanges all_row_ranges_;
    std::vector<uint64_t> row_mapping_;
};

}  // namespace paimon::parquet
