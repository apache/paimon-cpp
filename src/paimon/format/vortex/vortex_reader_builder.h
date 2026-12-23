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
#include <string>

#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/format/reader_builder.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_file_batch_reader.h"
#include "paimon/memory/memory_pool.h"

namespace paimon::vortex {

class VortexReaderBuilder : public ReaderBuilder {
 public:
    VortexReaderBuilder(const std::map<std::string, std::string>& options, int32_t batch_size)
        : options_(options),
          batch_size_(batch_size),
          pool_(GetDefaultPool()),
          arrow_pool_(GetArrowPool(pool_)) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        pool_ = pool;
        if (pool == nullptr) {
            arrow_pool_.reset();
        } else {
            arrow_pool_ = GetArrowPool(pool);
        }
        return this;
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input) const override {
        if (pool_ == nullptr) {
            return Status::Invalid("Vortex reader memory pool is nullptr");
        }
        VortexPredicateOptions predicate_options;
        PAIMON_ASSIGN_OR_RAISE(
            predicate_options.max_in_values,
            OptionsUtils::GetValueFromMap<uint32_t>(options_, kVortexReadInPushdownMaxValues,
                                                    kDefaultVortexReadInPushdownMaxValues));
        PAIMON_ASSIGN_OR_RAISE(
            predicate_options.row_filter_enabled,
            OptionsUtils::GetValueFromMap<bool>(options_, kVortexReadRowFilterEnabled,
                                                kDefaultVortexReadRowFilterEnabled));
        VortexIoCoalesceOptions coalesce_options;
        PAIMON_ASSIGN_OR_RAISE(coalesce_options.max_gap, OptionsUtils::GetValueFromMap<uint64_t>(
                                                             options_, kVortexReadIoCoalesceMaxGap,
                                                             kDefaultVortexReadIoCoalesceMaxGap));
        PAIMON_ASSIGN_OR_RAISE(
            coalesce_options.max_size,
            OptionsUtils::GetValueFromMap<uint64_t>(options_, kVortexReadIoCoalesceMaxSize,
                                                    kDefaultVortexReadIoCoalesceMaxSize));
        PAIMON_ASSIGN_OR_RAISE(uint32_t worker_threads,
                               OptionsUtils::GetValueFromMap<uint32_t>(
                                   options_, kVortexWorkerThreads, kDefaultVortexWorkerThreads));
        PAIMON_ASSIGN_OR_RAISE(
            bool auto_split_batch,
            OptionsUtils::GetValueFromMap<bool>(options_, kVortexReadAutoSplitBatchEnabled,
                                                kDefaultVortexReadAutoSplitBatchEnabled));
        return VortexFileBatchReader::Create(input, batch_size_, predicate_options,
                                             coalesce_options, worker_threads, auto_split_batch,
                                             pool_, arrow_pool_);
    }

 private:
    std::map<std::string, std::string> options_;
    int32_t batch_size_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

}  // namespace paimon::vortex
