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

#include "paimon/format/nimble/nimble_file_format.h"

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/format/nimble/nimble_reader_builder.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats_extractor.h"
#include "paimon/format/nimble/nimble_writer_builder.h"

namespace paimon::nimble {

Result<std::unique_ptr<ReaderBuilder>> NimbleFileFormat::CreateReaderBuilder(
    int32_t batch_size) const {
    if (batch_size <= 0) {
        return Status::Invalid("Nimble reader batch size must be positive, got ", batch_size);
    }
    return std::make_unique<NimbleReaderBuilder>(batch_size);
}

Result<std::unique_ptr<WriterBuilder>> NimbleFileFormat::CreateWriterBuilder(
    ::ArrowSchema* schema, int32_t /*batch_size*/) const {
    // The writer buffers whole stripes, so the write batch size does not apply.
    if (schema == nullptr) {
        return Status::Invalid("Nimble writer schema is nullptr");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> typed_schema,
                                      arrow::ImportSchema(schema));
    // Reject types Nimble cannot store before any file is created.
    PAIMON_RETURN_NOT_OK(BuildSchemaTree(*typed_schema).status());
    return std::make_unique<NimbleWriterBuilder>(typed_schema, options_);
}

Result<std::unique_ptr<FormatStatsExtractor>> NimbleFileFormat::CreateStatsExtractor(
    ::ArrowSchema* schema) const {
    if (schema == nullptr) {
        return Status::Invalid("Nimble stats schema is nullptr");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> typed_schema,
                                      arrow::ImportSchema(schema));
    return std::make_unique<NimbleStatsExtractor>(typed_schema);
}

}  // namespace paimon::nimble
