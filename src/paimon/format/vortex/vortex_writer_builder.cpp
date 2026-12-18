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

#include "paimon/format/vortex/vortex_writer_builder.h"

#include <string>

#include "arrow/type.h"
#include "paimon/common/options/memory_size.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/defs.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_format_writer.h"
#include "paimon/status.h"

namespace paimon::vortex {

Result<std::unique_ptr<FormatWriter>> VortexWriterBuilder::Build(
    const std::shared_ptr<OutputStream>& output, const std::string& compression) {
    if (pool_ == nullptr) {
        return Status::Invalid("Vortex writer memory pool is nullptr");
    }
    // Unconfigured columns use the edition's adaptive writer.
    (void)compression;
    VortexWriteOptions write_options;
    PAIMON_ASSIGN_OR_RAISE(write_options.edition,
                           OptionsUtils::GetValueFromMap<std::string>(options_, kVortexWriteEdition,
                                                                      kDefaultVortexWriteEdition));
    PAIMON_ASSIGN_OR_RAISE(write_options.worker_threads,
                           OptionsUtils::GetValueFromMap<uint32_t>(options_, kVortexWorkerThreads,
                                                                   kDefaultVortexWorkerThreads));
    if (schema_ == nullptr) {
        return Status::Invalid("Vortex writer schema is nullptr");
    }
    for (const auto& [field_option, value] :
         OptionsUtils::FetchOptionsWithPrefix(kVortexColumnPrefix, options_)) {
        const std::string key = kVortexColumnPrefix + field_option;
        // Only the last dot separates the option from the top-level field name.
        const auto separator = field_option.rfind('.');
        if (separator == std::string::npos || separator == 0) {
            return Status::Invalid("Missing column name or option suffix for ", key);
        }
        const auto indices = schema_->GetAllFieldIndices(field_option.substr(0, separator));
        if (indices.empty()) {
            continue;
        }
        if (indices.size() > 1) {
            return Status::Invalid("Ambiguous column in ", key);
        }
        if (write_options.columns.empty()) {
            write_options.columns.resize(schema_->num_fields(), kDefaultVortexColumnWriteOptions);
        }
        auto& column = write_options.columns[indices.front()];
        const std::string option = field_option.substr(separator + 1);
        if (option == kVortexColumnFileStatisticsEnabled) {
            PAIMON_ASSIGN_OR_RAISE(column.file_statistics_enabled,
                                   OptionsUtils::GetValueFromMap<bool>(options_, key));
            // File statistics are independent of the column layout.
            continue;
        }
        if (option == kVortexColumnCompression) {
            const std::string codec = StringUtils::ToLowerCase(value);
            if (codec == "zstd") {
                column.compression = vx_column_compression::ZSTD;
                PAIMON_ASSIGN_OR_RAISE(column.compression_level,
                                       OptionsUtils::GetValueFromMap<int32_t>(
                                           options_, Options::FILE_COMPRESSION_ZSTD_LEVEL,
                                           kDefaultVortexCompressionLevel));
            } else if (codec == "none") {
                column.compression = vx_column_compression::NONE;
            } else {
                return Status::Invalid("Expected zstd or none for ", key, ", got '", value, "'");
            }
        } else if (option == kVortexColumnRowBlockSize) {
            PAIMON_ASSIGN_OR_RAISE(column.row_block_size,
                                   OptionsUtils::GetValueFromMap<uint32_t>(options_, key));
            if (column.row_block_size == 0) {
                return Status::Invalid(key, " must be positive");
            }
        } else if (option == kVortexColumnZoneStatisticsEnabled) {
            PAIMON_ASSIGN_OR_RAISE(column.zone_statistics_enabled,
                                   OptionsUtils::GetValueFromMap<bool>(options_, key));
        } else if (option == kVortexColumnDataBlockTargetBytes) {
            auto bytes = MemorySize::ParseBytes(value);
            if (!bytes.ok() || bytes.value() == 0) {
                return Status::Invalid("Expected a positive byte size for ", key, ", got '", value,
                                       "'");
            }
            column.data_block_target_bytes = bytes.value();
        } else {
            continue;
        }
        column.has_override = true;
    }
    return VortexFormatWriter::Create(output, schema_, write_options, GetArrowPool(pool_));
}

}  // namespace paimon::vortex
