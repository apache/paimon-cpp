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
#include <limits>
#include <memory>
#include <optional>
#include <string>

#include "arrow/type_fwd.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_ffi.h"
#include "paimon/format/vortex/vortex_ffi_util.h"
#include "paimon/format/vortex/vortex_io_callbacks.h"
#include "paimon/format/vortex/vortex_predicate_converter.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"

namespace arrow {
class Array;
class DataType;
class MemoryPool;
class RecordBatchReader;
class Schema;
}  // namespace arrow

namespace paimon {
class Metrics;
class PredicateFilter;
}  // namespace paimon

namespace paimon::vortex {

/// All fields are populated before publication. Input callbacks and readers are per open.
struct VortexFileMeta {
    static Result<std::shared_ptr<const VortexFileMeta>> Load(
        const std::shared_ptr<VortexInputContext>& input_context, uint64_t file_size,
        const VortexIoCoalesceOptions& coalesce_options);

    VxFileMetaPtr handle;
    std::shared_ptr<arrow::Schema> file_schema;
    uint64_t total_rows;
    uint64_t file_size;
    int64_t estimated_size_bytes;
};

/// Reads a Vortex file via the vortex-ffi scan API.
class VortexFileBatchReader : public FileBatchReader {
 public:
    static Result<std::unique_ptr<VortexFileBatchReader>> Create(
        std::shared_ptr<VortexInputContext> input_context, uint64_t file_size,
        const std::shared_ptr<const VortexFileMeta>& meta, int32_t batch_size,
        const VortexPredicateOptions& predicate_options,
        const VortexIoCoalesceOptions& coalesce_options, uint32_t prefetch_workers,
        const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<arrow::MemoryPool>& arrow_pool);

    ~VortexFileBatchReader() override;

    Result<ReadBatch> NextBatch() override;
    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const override;
    /// Read fields must be unique and present in the file, including nested projections.
    /// Schema validation failures leave the active scan and row positions unchanged.
    Status SetReadSchema(::ArrowSchema* read_schema, const std::shared_ptr<Predicate>& predicate,
                         const std::optional<RoaringBitmap32>& selection_bitmap) override;
    Result<uint64_t> GetPreviousBatchFileRowId(uint64_t batch_row_id) const override;
    Result<uint64_t> GetNumberOfRows() const override;
    std::shared_ptr<Metrics> GetReaderMetrics() const override;
    void Close() override;
    bool SupportPreciseBitmapSelection() const override {
        return true;
    }

 private:
    class BitmapSelection {
     public:
        BitmapSelection(const RoaringBitmap32& bitmap, MemoryPool* pool);

        bool IsEmpty() const {
            return !bytes_;
        }
        void ApplyTo(vx_scan_options* options) const;

     private:
        PAIMON_UNIQUE_PTR<Bytes> bytes_;
        uint64_t begin_ = 0;
        uint64_t end_ = 0;
    };

    // Filters and bitmap selections both require the original physical row indices.
    class RowPositionState {
     public:
        void Reset() {
            *this = RowPositionState{};
        }
        VxExpressionPtr AppendRowIndex(const arrow::Schema& file_schema,
                                       const vx_expression* projection);
        void SetEof() {
            previous_batch_row_count_ = 0;
        }
        Status CaptureRowIndices(const std::shared_ptr<arrow::Array>& array);
        void RecordBatch(uint64_t row_count);
        Result<uint64_t> GetPhysicalRowId(uint64_t batch_row_id) const;

     private:
        uint64_t rows_emitted_ = 0;
        uint64_t previous_first_row_ = std::numeric_limits<uint64_t>::max();
        uint64_t previous_batch_row_count_ = 0;
        std::string row_idx_name_;
        std::shared_ptr<arrow::Array> previous_batch_row_idx_;
    };

    VortexFileBatchReader(int32_t batch_size, uint32_t prefetch_workers,
                          std::shared_ptr<VortexInputContext> input_context, VxSessionPtr session,
                          VxDataSourceHandle data_source, VxScanPtr scan,
                          const std::shared_ptr<arrow::Schema>& file_schema, uint64_t total_rows,
                          const VortexPredicateOptions& predicate_options,
                          const std::shared_ptr<MemoryPool>& pool,
                          const std::shared_ptr<arrow::MemoryPool>& arrow_pool);

    /// Pull the next Arrow array from the current partition stream, opening the next partition's
    /// stream when the current one is exhausted. Returns nullptr at end of scan.
    Result<std::shared_ptr<arrow::Array>> ReadNextArray();
    /// Create the single-use scan with the current projection, selection and predicate.
    Status CreateScan();
    /// Open the next partition as a reader of bounded Arrow batches.
    /// Returns false when there are no more partitions.
    Result<bool> OpenNextPartitionStream();
    /// Reshape a scanned batch to `read_schema_`, selecting columns by name and recursing into
    /// nested fields. Returns `array` unchanged when SetReadSchema has not been called.
    Result<std::shared_ptr<arrow::Array>> AlignToReadSchema(
        const std::shared_ptr<arrow::Array>& array) const;
    void CloseInternal();

    // Teardown order matters, so these are declared to be destroyed in a safe reverse order and
    // also reset explicitly in CloseInternal(): scan_ borrows data_source_, data_source_ reads
    // through input_context_, and the Arrow stream must be released while session_ is alive.
    int32_t batch_size_;
    uint32_t prefetch_workers_;
    std::shared_ptr<VortexInputContext> input_context_;
    VxSessionPtr session_;
    VxDataSourceHandle data_source_;
    VxScanPtr scan_;
    // Full file schema with standard Arrow types, as reported by GetFileSchema().
    std::shared_ptr<arrow::Schema> file_schema_;
    // The schema NextBatch must output, set by SetReadSchema (the projected read schema). Null
    // until SetReadSchema is called, in which case the full file schema is returned.
    std::shared_ptr<arrow::Schema> read_schema_;
    uint64_t total_rows_ = 0;

    std::shared_ptr<arrow::RecordBatchReader> current_reader_;
    std::shared_ptr<arrow::Array> current_batch_;
    int64_t current_batch_offset_ = 0;

    std::shared_ptr<MemoryPool> pool_;
    // An empty bitmap means EOF. A nonempty bitmap is consumed when scan creation succeeds.
    std::optional<BitmapSelection> pending_selection_;
    RowPositionState row_position_;

    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    VortexPredicateOptions predicate_options_;
    std::shared_ptr<PredicateFilter> predicate_filter_;
    std::shared_ptr<Metrics> metrics_;
    bool closed_ = false;
};

}  // namespace paimon::vortex
