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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "paimon/cache/cache.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/format/cached_reader_builder.h"
#include "paimon/format/parquet/parquet_file_batch_reader.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_metadata_cache.h"
#include "paimon/format/read_hints.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"

namespace paimon::parquet {

class ParquetReaderBuilder : public CachedReaderBuilder, public RowGroupFilterReaderBuilder {
 public:
    ParquetReaderBuilder(const std::map<std::string, std::string>& options, int32_t batch_size)
        : batch_size_(batch_size),
          pool_(GetDefaultPool()),
          arrow_pool_(GetArrowPool(pool_)),
          options_(options) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        pool_ = pool;
        if (pool == nullptr) {
            arrow_pool_.reset();
        } else {
            arrow_pool_ = GetArrowPool(pool);
        }
        return this;
    }

    ReaderBuilder* WithReadHints(const std::optional<ReadHints>& hints) override {
        hints_ = hints;
        return this;
    }

    Status PreloadCache(const std::string& uri,
                        const InputStreamSupplier& input_supplier) const override {
        PAIMON_RETURN_NOT_OK(ValidatePreload(uri, input_supplier));
        if (!arrow_pool_) {
            return Status::Invalid("Parquet reader memory pool is nullptr");
        }
        try {
            PAIMON_ASSIGN_OR_RAISE(
                ::parquet::ReaderProperties properties,
                ParquetFileBatchReader::CreateReaderProperties(options_, hints_, arrow_pool_));
            return ParquetMetadataCache(cache_, uri)
                .Preload(input_supplier, properties, arrow_pool_);
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::PreloadCache")
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input) const override {
        if (!arrow_pool_) {
            return Status::Invalid("Parquet reader memory pool is nullptr");
        }
        try {
            if (!input) {
                return Status::Invalid("Parquet input stream is nullptr");
            }
            PAIMON_ASSIGN_OR_RAISE(int64_t file_length, input->Length());
            auto stream =
                std::make_shared<ArrowInputStreamAdapter>(input, file_length, arrow_pool_);
            auto storage_read_bytes = stream->StorageReadBytes();
            std::unique_ptr<ParquetMetadataCache> metadata_cache;
            if (const auto uri = GetCacheUriIfAvailable(*input)) {
                metadata_cache = std::make_unique<ParquetMetadataCache>(cache_, *uri);
            }
            return ParquetFileBatchReader::Create(
                std::move(stream), options_, batch_size_, std::move(metadata_cache),
                std::move(storage_read_bytes), hints_, arrow_pool_);
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::Build")
    }

 private:
    int32_t batch_size_ = -1;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::map<std::string, std::string> options_;
    std::optional<ReadHints> hints_;
};

}  // namespace paimon::parquet
