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
#include "paimon/common/utils/arrow/arrow_utils.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/options_utils.h"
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
    for (const std::string prefix :
         {kVortexColumnCompressionPrefix, kVortexColumnRowBlockSizePrefix,
          kVortexColumnDataBlockTargetBytesPrefix}) {
        if (options_.count(prefix)) {
            return Status::Invalid("Missing column name for ", prefix);
        }
        for (const auto& [name, value] : OptionsUtils::FetchOptionsWithPrefix(prefix, options_)) {
            const std::string key = prefix + name;
            const int32_t index = schema_->GetFieldIndex(name);
            if (index < 0) {
                return Status::Invalid("Unknown or ambiguous column in ", key);
            }
            if (write_options.columns.empty()) {
                write_options.columns.resize(schema_->num_fields());
            }
            auto& column = write_options.columns[index];
            column.has_override = true;
            if (prefix == kVortexColumnCompressionPrefix) {
                auto codec = ArrowUtils::GetCompressionType(value);
                if (!codec.ok() || (codec.value() != arrow::Compression::ZSTD &&
                                    codec.value() != arrow::Compression::UNCOMPRESSED)) {
                    return Status::Invalid("Expected zstd or none for ", key, ", got '", value,
                                           "'");
                }
                if (codec.value() == arrow::Compression::ZSTD) {
                    column.compression = VortexColumnCompression::ZSTD;
                    PAIMON_ASSIGN_OR_RAISE(column.zstd_level,
                                           OptionsUtils::GetValueFromMap<int32_t>(
                                               options_, Options::FILE_COMPRESSION_ZSTD_LEVEL,
                                               kDefaultVortexZstdLevel));
                } else {
                    column.compression = VortexColumnCompression::NONE;
                }
            } else if (prefix == kVortexColumnRowBlockSizePrefix) {
                PAIMON_ASSIGN_OR_RAISE(column.row_block_size,
                                       OptionsUtils::GetValueFromMap<uint32_t>(options_, key));
                if (column.row_block_size == 0) {
                    return Status::Invalid(key, " must be positive");
                }
            } else {
                auto bytes = MemorySize::ParseBytes(value);
                if (!bytes.ok() || bytes.value() == 0) {
                    return Status::Invalid("Expected a positive byte size for ", key, ", got '",
                                           value, "'");
                }
                column.data_block_target_bytes = bytes.value();
            }
        }
    }
    return VortexFormatWriter::Create(output, schema_, write_options, GetArrowPool(pool_));
}

}  // namespace paimon::vortex
