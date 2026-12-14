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

#include "paimon/format/nimble/nimble_writer_builder.h"

#include <string>

#include "paimon/common/options/memory_size.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/defs.h"
#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_format_defs.h"
#include "paimon/format/nimble/nimble_format_writer.h"
#include "paimon/status.h"

namespace paimon::nimble {

Result<std::unique_ptr<FormatWriter>> NimbleWriterBuilder::Build(
    const std::shared_ptr<OutputStream>& output, const std::string& compression) {
    if (pool_ == nullptr) {
        return Status::Invalid("Nimble writer memory pool is nullptr");
    }
    NimbleWriterOptions options;
    PAIMON_ASSIGN_OR_RAISE(options.compression.type, ParseCompressionType(compression));
    PAIMON_ASSIGN_OR_RAISE(
        options.compression.zstd_level,
        OptionsUtils::GetValueFromMap<int32_t>(options_, Options::FILE_COMPRESSION_ZSTD_LEVEL, 1));
    PAIMON_ASSIGN_OR_RAISE(
        options.compression.accept_ratio,
        OptionsUtils::GetValueFromMap<double>(options_, NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO,
                                              DEFAULT_NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO));
    if (!(options.compression.accept_ratio > 0.0 && options.compression.accept_ratio <= 1.0)) {
        return Status::Invalid(NIMBLE_WRITE_COMPRESSION_ACCEPT_RATIO, " must be in (0, 1], got ",
                               options.compression.accept_ratio);
    }

    int64_t stripe_size = DEFAULT_NIMBLE_WRITE_STRIPE_SIZE;
    auto stripe_size_iter = options_.find(NIMBLE_WRITE_STRIPE_SIZE);
    if (stripe_size_iter == options_.end()) {
        stripe_size_iter = options_.find(Options::FILE_BLOCK_SIZE);
    }
    if (stripe_size_iter != options_.end()) {
        PAIMON_ASSIGN_OR_RAISE(stripe_size, MemorySize::ParseBytes(stripe_size_iter->second));
    }
    if (stripe_size <= 0) {
        return Status::Invalid("Nimble stripe size must be positive, got ", stripe_size);
    }
    options.stripe_size = static_cast<uint64_t>(stripe_size);

    PAIMON_ASSIGN_OR_RAISE(int64_t stripe_max_rows, OptionsUtils::GetValueFromMap<int64_t>(
                                                        options_, NIMBLE_WRITE_STRIPE_MAX_ROWS,
                                                        DEFAULT_NIMBLE_WRITE_STRIPE_MAX_ROWS));
    if (stripe_max_rows <= 0 || stripe_max_rows > static_cast<int64_t>(UINT32_MAX)) {
        return Status::Invalid(NIMBLE_WRITE_STRIPE_MAX_ROWS, " must be in [1, ", UINT32_MAX,
                               "], got ", stripe_max_rows);
    }
    options.stripe_max_rows = static_cast<uint64_t>(stripe_max_rows);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<NimbleFormatWriter> writer,
                           NimbleFormatWriter::Create(output, schema_, options, pool_));
    return std::unique_ptr<FormatWriter>(std::move(writer));
}

}  // namespace paimon::nimble
