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
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/common/global_index/multivalue/multi_value_global_indexer.h"

#include <utility>

#include "arrow/c/bridge.h"
#include "fmt/format.h"
#include "paimon/common/global_index/bitmap/bitmap_global_index_options.h"
#include "paimon/common/global_index/multivalue/multi_value_bitmap_index_reader.h"
#include "paimon/common/options/memory_size.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/executor.h"

namespace paimon {

Result<std::unique_ptr<MultiValueGlobalIndexer>> MultiValueGlobalIndexer::Create(
    const std::map<std::string, std::string>& options) {
    PAIMON_ASSIGN_OR_RAISE(std::string fallback_scan_max_size_string,
                           OptionsUtils::GetValueFromMap<std::string>(
                               options, BitmapGlobalIndexOptions::kBitmapIndexFallbackScanMaxSize,
                               BitmapGlobalIndexOptions::kDefaultBitmapIndexFallbackScanMaxSize));
    PAIMON_ASSIGN_OR_RAISE(int64_t fallback_scan_max_size,
                           MemorySize::ParseBytes(fallback_scan_max_size_string));
    return std::unique_ptr<MultiValueGlobalIndexer>(
        new MultiValueGlobalIndexer(fallback_scan_max_size));
}

Result<std::optional<std::vector<std::string>>> MultiValueGlobalIndexer::GetExtraFieldNames()
    const {
    return std::optional<std::vector<std::string>>(std::nullopt);
}

Result<std::shared_ptr<GlobalIndexWriter>> MultiValueGlobalIndexer::CreateWriter(
    const std::string& /*field_name*/, ::ArrowSchema* /*arrow_schema*/,
    const std::shared_ptr<GlobalIndexFileWriter>& /*file_writer*/,
    const std::shared_ptr<MemoryPool>& /*pool*/) const {
    return Status::NotImplemented(
        "Writing multivalue global indexes is not implemented in paimon-cpp.");
}

Result<std::shared_ptr<GlobalIndexReader>> MultiValueGlobalIndexer::CreateReader(
    ::ArrowSchema* arrow_schema, const std::shared_ptr<GlobalIndexFileReader>& file_reader,
    const std::vector<GlobalIndexIOMeta>& files, int64_t total_row_count,
    const std::optional<std::vector<Range>>& /*row_ranges*/,
    const std::shared_ptr<MemoryPool>& pool) const {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                      arrow::ImportSchema(arrow_schema));
    if (schema->num_fields() != 1) {
        return Status::Invalid(
            "invalid schema for MultiValueBitmapIndexReader, supposed to have single field.");
    }
    const std::shared_ptr<arrow::DataType>& field_type = schema->field(0)->type();
    if (field_type->id() != arrow::Type::LIST) {
        return Status::Invalid(
            fmt::format("Multivalue index requires a LIST column, but column '{}' has type {}.",
                        schema->field(0)->name(), field_type->ToString()));
    }
    const auto& list_type = checked_cast<const arrow::ListType&>(*field_type);
    std::shared_ptr<Executor> executor;
    if (files.size() > 1) {
        executor = CreateDefaultExecutor();
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<MultiValueBitmapIndexReader> reader,
                           MultiValueBitmapIndexReader::Create(
                               file_reader, files, list_type.value_type(), fallback_scan_max_size_,
                               total_row_count, pool, executor));
    return std::shared_ptr<GlobalIndexReader>(std::move(reader));
}

}  // namespace paimon
