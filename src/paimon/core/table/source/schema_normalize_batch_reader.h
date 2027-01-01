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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied.  See the License for the specific language
 * governing permissions and limitations under the License.
 */

#pragma once

#include <memory>
#include <string>
#include <unordered_map>

#include "paimon/reader/batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace arrow {
class Field;
class KeyValueMetadata;
class Schema;
}  // namespace arrow

namespace paimon {
class RoaringBitmap32;

/// Normalizes the ArrowSchema of every batch emitted by a TableRead reader to align with the
/// logical target output schema without copying ArrowArray buffers or decoding dictionaries.
class SchemaNormalizeBatchReader final : public BatchReader {
 public:
    /// Wraps `reader` targeting `target_schema`. Returns `reader` unchanged when it already
    /// targets an equal schema; otherwise unwraps and wraps the underlying reader once.
    static std::unique_ptr<BatchReader> ApplyIfNeeded(
        std::unique_ptr<BatchReader> reader, const std::shared_ptr<arrow::Schema>& target_schema);

    Result<ReadBatch> NextBatch() override;
    Result<ReadBatchWithBitmap> NextBatchWithBitmap() override;
    std::shared_ptr<Metrics> GetReaderMetrics() const override;
    void Close() override;

 private:
    static std::unique_ptr<BatchReader> Unwrap(std::unique_ptr<BatchReader> reader);

    SchemaNormalizeBatchReader(std::unique_ptr<BatchReader> reader,
                               std::shared_ptr<arrow::Schema> target_schema);

    Status Normalize(ReadBatch* batch, const RoaringBitmap32* valid_bitmap = nullptr);

    std::unique_ptr<BatchReader> reader_;
    std::shared_ptr<arrow::Schema> target_schema_;
    std::shared_ptr<const arrow::KeyValueMetadata> root_metadata_;
    std::unordered_map<std::string, std::shared_ptr<arrow::Field>> root_fields_;
    Status failure_;
    bool closed_ = false;
};

}  // namespace paimon
