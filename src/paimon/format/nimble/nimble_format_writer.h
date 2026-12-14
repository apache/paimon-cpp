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
#include <map>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "paimon/format/format_writer.h"
#include "paimon/format/nimble/nimble_column_writer.h"
#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/format/nimble/nimble_tablet_writer.h"
#include "paimon/format/written_file_stats_provider.h"
#include "paimon/result.h"

namespace arrow {
class Schema;
class StructArray;
}  // namespace arrow

namespace paimon {
class MemoryPool;
class Metrics;
class OutputStream;
}  // namespace paimon

namespace paimon::nimble {

struct NimbleWriterOptions {
    CompressionOptions compression;
    /// Buffered bytes at which a stripe is written.
    uint64_t stripe_size = DEFAULT_NIMBLE_WRITE_STRIPE_SIZE;
    /// Largest number of rows in a stripe.
    uint64_t stripe_max_rows = DEFAULT_NIMBLE_WRITE_STRIPE_MAX_ROWS;
};

/// Writes Arrow record batches to a Nimble file.
class NimbleFormatWriter : public FormatWriter, public WrittenFileStatsProvider {
 public:
    /// The values of the open stripe are buffered in memory from `pool`, the largest buffers of
    /// the writer, which grow to the raw size of a stripe.
    static Result<std::unique_ptr<NimbleFormatWriter>> Create(
        const std::shared_ptr<OutputStream>& output, const std::shared_ptr<arrow::Schema>& schema,
        const NimbleWriterOptions& options, const std::shared_ptr<MemoryPool>& pool);

    /// `batch` is a struct array of the writer schema without null rows. It may start at a
    /// non-zero offset, as a slice of a larger batch does. Fails with OutOfMemory when the memory
    /// pool rejects an allocation, after which the writer is failed like after any write error.
    Status AddBatch(::ArrowArray* batch) override;
    Status Flush() override;
    Status Finish() override;
    Result<bool> ReachTargetSize(bool suggested_check, int64_t target_size) const override;
    std::shared_ptr<Metrics> GetWriterMetrics() const override;
    Status AddMetadata(const std::map<std::string, std::string>& metadata) override;
    Result<ColumnStatsVector> ExtractWrittenFileStats(
        const std::shared_ptr<MemoryPool>& pool) const override;

 private:
    NimbleFormatWriter(const std::shared_ptr<OutputStream>& output,
                       const std::shared_ptr<arrow::Schema>& schema,
                       const NimbleWriterOptions& options, const std::shared_ptr<MemoryPool>& pool,
                       std::unique_ptr<SchemaNode> root,
                       std::vector<std::unique_ptr<FieldWriter>> writers);

    uint64_t BufferedBytes() const;
    /// Buffers the rows of `struct_array`, writing stripes as they fill up. Throws std::bad_alloc
    /// when an allocation fails, which AddBatch() converts.
    Status WriteRows(const arrow::StructArray& struct_array);
    /// The status of an allocation that failed while `operation` ran, naming the file.
    Status OutOfMemoryError(const char* operation, const std::bad_alloc& error) const;
    Status FlushStripe();
    Status WriteMetadataSections();

    std::shared_ptr<OutputStream> output_;
    std::shared_ptr<arrow::Schema> schema_;
    NimbleWriterOptions options_;
    /// Declared before `writers_`, whose buffers it holds, so it outlives them.
    std::shared_ptr<MemoryPool> pool_;
    std::unique_ptr<SchemaNode> root_;
    std::vector<std::unique_ptr<FieldWriter>> writers_;
    Encoder encoder_;
    TabletWriter tablet_;
    uint32_t stream_count_;
    uint64_t buffered_rows_ = 0;
    uint64_t total_records_written_ = 0;
    std::map<std::string, std::string> user_metadata_;
    std::vector<StripeStats> stripe_stats_;
    std::shared_ptr<Metrics> metrics_;
    bool finished_ = false;
    bool failed_ = false;
};

}  // namespace paimon::nimble
