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
#include <utility>

#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/format/cached_reader_builder.h"
#include "paimon/format/vortex/vortex_defs.h"
#include "paimon/format/vortex/vortex_file_batch_reader.h"
#include "paimon/memory/memory_pool.h"

namespace paimon::vortex {

class VortexReaderBuilder : public CachedReaderBuilder {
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

    Result<std::shared_ptr<CacheKey>> GetReaderCacheKey(const std::string& uri) const override {
        if (uri.empty()) {
            return Status::Invalid("Vortex reader cache requires a non-empty input URI");
        }
        return CacheKey::ForKind(uri, /*position=*/-1, /*length=*/-1, CacheKind::DATA_FILE_FOOTER);
    }

    Result<std::shared_ptr<CacheValue>> PreloadCache(
        const std::shared_ptr<InputStream>& input) const override {
        if (!cache_ || !input) {
            return Status::Invalid("Vortex cache preloading requires a cache and input stream");
        }
        PAIMON_ASSIGN_OR_RAISE(std::string uri, input->GetUri());
        PAIMON_ASSIGN_OR_RAISE(VortexIoCoalesceOptions options, GetCoalesceOptions());
        PAIMON_ASSIGN_OR_RAISE(uint64_t size, GetFileSize(*input));
        auto context = std::make_shared<VortexInputContext>(input);
        return GetOrLoadMetadata(uri, context, size, options);
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input) const override {
        if (pool_ == nullptr) {
            return Status::Invalid("Vortex reader memory pool is nullptr");
        }
        if (!input || !arrow_pool_ || batch_size_ <= 0) {
            return Status::Invalid(
                "Vortex reader requires non-null input and memory pools, and positive batch size");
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
        PAIMON_ASSIGN_OR_RAISE(uint32_t worker_threads,
                               OptionsUtils::GetValueFromMap<uint32_t>(
                                   options_, kVortexWorkerThreads, kDefaultVortexWorkerThreads));
        PAIMON_ASSIGN_OR_RAISE(VortexIoCoalesceOptions options, GetCoalesceOptions());
        PAIMON_ASSIGN_OR_RAISE(uint64_t size, GetFileSize(*input));
        auto context = std::make_shared<VortexInputContext>(input);
        std::shared_ptr<const VortexFileMeta> meta;
        if (const auto uri = GetCacheUriIfAvailable(*input)) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> value,
                                   GetOrLoadMetadata(*uri, context, size, options));
            meta = CacheValue::Get<const VortexFileMeta>(value);
        }
        return VortexFileBatchReader::Create(std::move(context), size, meta, batch_size_,
                                             predicate_options, options, worker_threads, pool_,
                                             arrow_pool_);
    }

 private:
    static Result<uint64_t> GetFileSize(const InputStream& input) {
        PAIMON_ASSIGN_OR_RAISE(int64_t length, input.Length());
        PAIMON_RETURN_NOT_OK(ValidateValueNonNegative(length, "Vortex input length"));
        return static_cast<uint64_t>(length);
    }

    Result<VortexIoCoalesceOptions> GetCoalesceOptions() const {
        VortexIoCoalesceOptions coalesce_options;
        PAIMON_ASSIGN_OR_RAISE(coalesce_options.max_gap, OptionsUtils::GetValueFromMap<uint64_t>(
                                                             options_, kVortexReadIoCoalesceMaxGap,
                                                             kDefaultVortexReadIoCoalesceMaxGap));
        PAIMON_ASSIGN_OR_RAISE(
            coalesce_options.max_size,
            OptionsUtils::GetValueFromMap<uint64_t>(options_, kVortexReadIoCoalesceMaxSize,
                                                    kDefaultVortexReadIoCoalesceMaxSize));
        return coalesce_options;
    }

    Result<std::shared_ptr<CacheValue>> GetOrLoadMetadata(
        const std::string& uri, const std::shared_ptr<VortexInputContext>& context, uint64_t size,
        const VortexIoCoalesceOptions& options) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheKey> key, GetReaderCacheKey(uri));
        auto supplier =
            [context, size,
             options](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<const VortexFileMeta> meta,
                                   VortexFileMeta::Load(context, size, options));
            return std::make_shared<ObjectCacheValue<const VortexFileMeta>>(meta, CacheCallback(),
                                                                            meta->weight);
        };
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> value, cache_->Get(key, supplier));
        auto meta = CacheValue::Get<const VortexFileMeta>(value);
        if (!meta || !meta->handle || !meta->file_schema) {
            return Status::Invalid("Vortex metadata cache returned an invalid value");
        }
        if (meta->file_size != size) {
            return Status::Invalid("Vortex file size differs from cached metadata");
        }
        return value;
    }

    std::map<std::string, std::string> options_;
    int32_t batch_size_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
};

}  // namespace paimon::vortex
