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

#include <memory>

#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/format/reader_builder.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_file_batch_reader.h"
#include "paimon/memory/memory_pool.h"

namespace paimon::vortex {

class VortexReaderBuilder : public ReaderBuilder {
 public:
    explicit VortexReaderBuilder(int32_t batch_size,
                                 const VortexPredicateOptions& predicate_options,
                                 const VortexIoCoalesceOptions& coalesce_options,
                                 uint32_t worker_threads)
        : batch_size_(batch_size),
          predicate_options_(predicate_options),
          coalesce_options_(coalesce_options),
          worker_threads_(worker_threads),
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
        return VortexFileBatchReader::Create(input, batch_size_, predicate_options_,
                                             coalesce_options_, worker_threads_, arrow_pool_);
    }

 private:
    int32_t batch_size_;
    VortexPredicateOptions predicate_options_;
    VortexIoCoalesceOptions coalesce_options_;
    uint32_t worker_threads_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

}  // namespace paimon::vortex
